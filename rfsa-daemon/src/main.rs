//! Daemon: one replica per process, peers over UDP, driven in real time by the core scheduler.
//!
//!   rfsa-daemon --id 0 --peers 127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002 --data ./n0
//!               --key-file cluster.key [--app bank] --accounts a=100,b=100 [--hb 50] [--rtx 200] [--fetch-after 10]
//!               [--socket PATH] [--checkpoint 30000] [--evict MS] [--retire MS] [--max-unstable N]
//!   rfsa-daemon --listen 127.0.0.1:7003 --join 127.0.0.1:7000 --data ./n3 --key-file cluster.key ...
//!
//! --key-file holds the cluster's shared secret (at least 16 bytes; surrounding whitespace is
//! ignored, so `openssl rand -hex 32 > cluster.key` works): every node of a cluster needs the same
//! one, and peer messages without its tag are dropped (see net.rs).
//! --app picks the replicated application (src/apps, a sm::StateMachine): bank (the default; its
//! accounts come from --accounts) or kv. Every node of a cluster must run the same one.
//! --peers lists the founding nodes, this one included; a node's id is its position in the list.
//! --join: a new node asks a running member to be admitted (a vote, see core/node.py), gets the
//! next id and starts from a snapshot, refusing writes until then. Every node's peer list then
//! grows, and is kept in state.json: restart a joined node with the same --listen and --data.
//! --evict: vote out peers silent that long, so the rest keep finalizing (off by default; see
//! core/node.py). An evicted node's writes from then on are dropped; it rejoins from a snapshot,
//! refusing writes until readmitted. --retire: with --evict, retire a node voted out that long ago:
//! its leftover writes are dropped everywhere, nothing is sent to it, and it can come back only
//! with --join, as a new node (off by default).
//! With --evict or --join a node also listens for TCP on its peer
//! address: a snapshot too big for one datagram arrives that way (see net.rs).
//! --max-unstable: refuse client writes while this node holds N or more events that aren't final
//! yet (stored or waiting for parents), so a stall (a partition, a silent peer before --evict)
//! costs refused writes instead of unbounded memory. Peers' events and votes still get in.
//! --socket defaults to <data>/rfsa.sock (Unix) or \\.\pipe\rfsa-<udp port> (Windows).
//! Ingress is one JSON command per line, on stdin (replies on stdout) or on the socket:
//!   {"cmd":"write","payload":OP}   -> {"id": ...}; OP is one of the application's operations, e.g.
//!                                     {"op":"deposit","acct":"a","amt":5} (bank),
//!                                     {"op":"cas","key":"k","expect":null,"val":"v"} (kv)
//!   {"cmd":"state"}                -> {"state" (tentative), "checkpoint" (stable), "tips",
//!                                        "delivered" (a count), "epoch", "out", "id" (null while
//!                                        joining),
//!                                        "peers"}
//!   {"cmd":"status","id":ID}       -> {"stage": "tentative" | "final" | "voided" | "unknown",
//!                                        "applied": bool (null for a vote)}: what became of a
//!                                        write. "final" is kept for the last 10,000 folded
//!   {"cmd":"block","peers":[2]}    -> cut this node off from those peers; [] heals
//!   {"cmd":"loss","rate":0.05}     -> drop that fraction of incoming peer datagrams; 0 heals
//!   {"cmd":"subscribe"}            -> socket only: {"ok":true}, then {"event":{...}} per delivery,
//!                                     {"final": id, "applied"} as each event folds, and
//!                                     {"changed": id, "applied"} when a tentative outcome flips
//!   {"cmd":"shutdown"}             -> same as SIGINT / SIGTERM / Ctrl-C: flush state, exit
//! State is checkpointed to <data>/state.json every --checkpoint ms; between checkpoints every
//! delivered event goes to <data>/events.log, on disk before each frontier advert (see wal.rs).
//! While that log can't be written, the node neither advertises nor folds. If a write that a final
//! answer or an installed snapshot depends on fails, the process exits with status 1 before any
//! client hears of it; restarted, it recovers from what is on disk.
mod ingress;
mod wal;

use std::cell::RefCell;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use rfsa_daemon::apps::bank::{BankLedger, Balances};
use rfsa_daemon::apps::kv::KvStore;
use rfsa_daemon::core::node::{Action, Ctx, Msg, Node, Stats};
use rfsa_daemon::net::{self, UdpNet};
use rfsa_daemon::scheduler::Sim;
use rfsa_daemon::sm::StateMachine;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::UdpSocket;
use tokio::sync::{broadcast, mpsc};

const USAGE: &str = "usage: rfsa-daemon (--id N --peers ADDR,ADDR,... | --listen ADDR --join ADDR) --data DIR \
                     --key-file PATH ([--app bank] --accounts NAME=AMT,... | --app kv) [--hb MS] [--rtx MS] [--fetch-after MS] \
                     [--socket PATH] [--checkpoint MS] [--evict MS] [--retire MS] [--max-unstable N]";

enum App {
    Bank(Balances),
    Kv,
}

struct Config {
    id: usize,
    peers: Vec<SocketAddr>, // empty when joining
    listen: SocketAddr,
    join: Option<SocketAddr>,
    data: PathBuf,
    key: Vec<u8>,
    socket: String,
    hb: f64,
    rtx: f64,
    fetch_after: f64,
    checkpoint: f64,
    evict: Option<f64>,
    retire: Option<f64>,
    max_unstable: Option<usize>,
    calm: bool,
    mono_keys: BTreeSet<String>,
}

fn parse_args() -> Result<(Config, App), String> {
    let mut m = HashMap::new();
    let mut calm = false;
    let mut it = std::env::args().skip(1);
    while let Some(k) = it.next() {
        let k = k.strip_prefix("--").ok_or(format!("unexpected argument {k}"))?.to_string();
        if k == "calm" {
            calm = true;
            continue;
        }
        let v = it.next().ok_or(format!("--{k} needs a value"))?;
        m.insert(k, v);
    }
    let get = |k: &str| m.get(k).ok_or(format!("missing --{k}"));
    let ms = |k: &str, d: f64| m.get(k).map_or(Ok(d), |v| v.parse().map_err(|_| format!("bad --{k}")));
    let addr = |k: &str| get(k)?.parse::<SocketAddr>().map_err(|_| format!("bad --{k}"));
    let (id, peers, listen, join) = if m.contains_key("join") {
        if m.contains_key("peers") || m.contains_key("id") {
            return Err("--join takes --listen instead of --id and --peers".into());
        }
        (0, vec![], addr("listen")?, Some(addr("join")?))
    } else {
        let peers = get("peers")?
            .split(',')
            .map(|p| p.parse().map_err(|_| format!("bad peer address {p}")))
            .collect::<Result<Vec<SocketAddr>, _>>()?;
        let id: usize = get("id")?.parse().map_err(|_| "bad --id")?;
        let listen = *peers.get(id).ok_or("--id is not a position in --peers")?;
        (id, peers, listen, None)
    };
    let app = match m.get("app").map_or("bank", String::as_str) {
        "bank" => App::Bank(
            get("accounts")?
                .split(',')
                .map(|kv| {
                    let (k, v) = kv.split_once('=').ok_or(format!("bad account {kv}, want NAME=AMT"))?;
                    Ok((k.to_string(), v.parse().map_err(|_| format!("bad amount in {kv}"))?))
                })
                .collect::<Result<Balances, String>>()?,
        ),
        "kv" => App::Kv,
        a => return Err(format!("unknown --app {a}, want bank or kv")),
    };
    let data: PathBuf = get("data")?.into();
    let key = std::fs::read(get("key-file")?).map_err(|e| format!("--key-file: {e}"))?;
    let key = key.trim_ascii().to_vec();
    if key.len() < 16 {
        return Err("--key-file: the key must be at least 16 bytes (e.g. openssl rand -hex 32)".into());
    }
    let socket = match m.get("socket") {
        Some(s) => s.clone(),
        None if cfg!(windows) => format!(r"\\.\pipe\rfsa-{}", listen.port()),
        None => data.join("rfsa.sock").to_string_lossy().into_owned(),
    };
    let checkpoint = ms("checkpoint", 30_000.0)?;
    if !(checkpoint >= 1.0) {
        return Err("--checkpoint must be at least 1 ms".into());
    }
    let cfg = Config {
        id,
        peers,
        listen,
        join,
        data,
        key,
        socket,
        hb: ms("hb", 50.0)?,
        rtx: ms("rtx", 200.0)?,
        fetch_after: ms("fetch-after", 10.0)?,
        checkpoint,
        evict: m.get("evict").map(|v| v.parse().map_err(|_| "bad --evict")).transpose()?,
        retire: m.get("retire").map(|v| v.parse().map_err(|_| "bad --retire")).transpose()?,
        max_unstable: m.get("max-unstable").map(|v| v.parse().map_err(|_| "bad --max-unstable")).transpose()?,
        calm,
        mono_keys: m
            .get("mono-keys")
            .map(|s| s.split(',').filter(|k| !k.is_empty()).map(str::to_string).collect())
            .unwrap_or_default(),
    };
    if cfg.retire.is_some() && cfg.evict.is_none() {
        return Err("--retire needs --evict".into());
    }
    Ok((cfg, app))
}

/// Resolves on Ctrl-C / SIGINT, or on SIGTERM (systemd, Docker) where that exists.
async fn stop_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut term = signal(SignalKind::terminate()).expect("install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let (cfg, app) = parse_args().unwrap_or_else(|e| {
        eprintln!("rfsa-daemon: {e}\n{USAGE}");
        std::process::exit(2)
    });
    let r = match app {
        App::Bank(accounts) => run(cfg, BankLedger(accounts)).await,
        App::Kv => run(cfg, KvStore::default()).await,
    };
    if let Err(e) = r {
        eprintln!("rfsa-daemon: {e}");
        std::process::exit(1)
    }
}

/// Host one replica of state machine `sm` (its initial state; state.json wins if present).
async fn run<S: StateMachine>(cfg: Config, sm: S) -> io::Result<()> {
    std::fs::create_dir_all(&cfg.data)?;
    let state = cfg.data.join("state.json");
    let peers: Vec<String> = cfg.peers.iter().map(SocketAddr::to_string).collect();
    let mut node = match std::fs::read(&state) {
        Ok(b) => serde_json::from_slice::<Node<S>>(&b).map_err(io::Error::other)?,
        Err(e) if e.kind() == io::ErrorKind::NotFound => match cfg.join {
            Some(seed) => Node::joiner(cfg.listen.to_string(), seed.to_string(), sm),
            None => Node::new(cfg.id, peers.clone(), sm),
        },
        Err(e) => return Err(e),
    };
    if node.peers.is_empty() && node.joining.is_none() {
        // saved before nodes could join: membership was --peers
        if node.n != peers.len() {
            return Err(io::Error::other(format!("{} belongs to a cluster of {}", state.display(), node.n)));
        }
        node.addr = peers[node.i].clone();
        node.peers = peers;
    }
    if node.addr != cfg.listen.to_string() {
        return Err(io::Error::other(format!("{} belongs to the node at {}", state.display(), node.addr)));
    }
    node.calm = cfg.calm;
    node.mono_keys = cfg.mono_keys.clone();
    node.can_evict = cfg.evict.is_some();
    node.ensure_cluster_id();

    let sock = Arc::new(UdpSocket::bind(cfg.listen).await?);
    let net = UdpNet::new(sock.clone(), net::peer_key(&cfg.key));
    let (stream_tx, mut streams) = mpsc::channel::<(SocketAddr, Vec<u8>)>(4);
    if cfg.evict.is_some() || node.joining.is_some() {
        net::listen_streams(cfg.listen, stream_tx).await?;
    }
    let rx = net.clone();
    let (events, _) = broadcast::channel::<String>(1024);
    let (req_tx, mut reqs) = mpsc::channel::<ingress::Req>(64);
    ingress::listen(&cfg.socket, req_tx, events.clone())?;
    let mut cx = Ctx {
        sim: Sim::default(),
        net: Box::new(net),
        stats: Stats::default(),
        hook: Box::new(|_, _| {}), // replay below must not re-log or re-announce
        notice: Box::new(|_| {}),
        n: node.n,
        fetch_after: cfg.fetch_after,
        rtx: cfg.rtx,
        hb: cfg.hb,
        t_evict: cfg.evict,
        t_retire: cfg.retire,
    };
    let (log, replay) = wal::EventLog::open(&cfg.data.join("events.log"))?;
    if !replay.is_empty() {
        eprintln!("rfsa-daemon: replaying {} logged events", replay.len());
    }
    for entry in replay {
        match entry {
            wal::Entry::Event(ev) => node.restore(ev, &mut cx),
            wal::Entry::Folded { folded } => node.refold(&folded, &mut cx),
            wal::Entry::XShardAck { xshard_ack } => node.replay_xshard_ack(&xshard_ack),
        }
    }
    let log = Rc::new(RefCell::new(log));
    let hook_log = log.clone();
    let notices = events.clone();
    cx.hook = Box::new(move |i, ev| {
        let mut log = hook_log.borrow_mut();
        log.append(ev);
        // this node's own event goes to its peers next. If it could be lost here while they have
        // it, a restart would reuse its seq for another event: so it reaches the OS first, or the
        // process stops before sending it
        if ev.author == i && !log.flush() {
            eprintln!("rfsa-daemon: event log: can't write this node's own event; stopping");
            std::process::exit(1);
        }
        let _ = events.send(json!({"event": ev}).to_string()); // Err = no subscribers
    });
    cx.notice = Box::new(move |n| drop(notices.send(n.to_string())));
    node.resume(&mut cx);
    cx.sim.at(0.0, Action::Advertise(node.i));
    cx.sim.at(25.0, Action::Compact(node.i));
    match &node.joining {
        Some(seed) => eprintln!("rfsa-daemon: joining via {seed} from {}, ingress {}", cfg.listen, cfg.socket),
        None => eprintln!("rfsa-daemon: node {} of {} on {}, ingress {}", node.i, node.n, cfg.listen, cfg.socket),
    }

    // simulated ms = wall-clock ms since start, so the core runs unchanged in real time
    let start = Instant::now();
    let now = || start.elapsed().as_secs_f64() * 1000.0;
    let mut stdin = BufReader::new(tokio::io::stdin()).lines();
    let mut stdin_open = true;
    let mut stop = pin!(stop_signal());
    let mut checkpoint = tokio::time::interval(Duration::from_secs_f64(cfg.checkpoint / 1000.0));
    checkpoint.tick().await; // the first tick is immediate; the state on disk is already current
    let mut buf = vec![0u8; 65_536];
    loop {
        while let Some(a) = cx.sim.next(now()) {
            // an advert lets peers fold what it covers, and folding tells clients their answers are
            // final: neither may get ahead of the disk
            if matches!(a, Action::Advertise(_) | Action::Compact(_)) {
                if let Err(e) = log.borrow_mut().sync() {
                    eprintln!("rfsa-daemon: event log: {e}; not advertising or folding until a checkpoint succeeds");
                    cx.sim.at(cx.hb, a);
                    continue;
                }
            }
            let compact = matches!(a, Action::Compact(_));
            let before = compact.then(|| node.ledger.folded.clone());
            node.handle(a, &mut cx);
            // what folded must be on disk before a client can be told it is final
            if compact && node.ledger.folded != before.flatten() {
                let mut log = log.borrow_mut();
                log.folded(node.ledger.folded.as_ref().unwrap());
                if let Err(e) = log.sync() {
                    // nothing reaches a client until this loop yields: stop now, and a restart
                    // re-folds from the log what it can, rather than take a "final" back
                    eprintln!("rfsa-daemon: event log: {e}; stopping: what just folded isn't on disk");
                    std::process::exit(1);
                }
            }
            flush_durable(&mut node, &mut cx, &log);
            if node.needs_checkpoint {
                node.needs_checkpoint = false;
                if let Err(e) = checkpoint_now(&node, &state, &mut log.borrow_mut()) {
                    eprintln!("rfsa-daemon: checkpoint after reemit_mono: {e}; stopping");
                    std::process::exit(1);
                }
            }
        }
        let wake = start + Duration::from_secs_f64(cx.sim.peek().unwrap_or(now() + 1000.0) / 1000.0);
        tokio::select! {
            _ = tokio::time::sleep_until(wake.into()) => {}
            r = sock.recv_from(&mut buf) => match r {
                Ok((len, from)) => {
                    if let Some((src, msg)) = rx.decode(&buf[..len], from, &node) {
                        cx.sim.t = now();
                        on_peer(src, msg, &mut node, &mut cx, &state, &log);
                    }
                }
                // Windows reports an earlier send to a closed port this way; UDP loss is tolerated
                Err(e) if e.kind() == io::ErrorKind::ConnectionReset => {}
                Err(e) => eprintln!("rfsa-daemon: recv: {e}"),
            },
            Some((from, bytes)) = streams.recv() => {
                if let Some((src, msg)) = rx.decode(&bytes, from, &node) {
                    cx.sim.t = now();
                    on_peer(src, msg, &mut node, &mut cx, &state, &log);
                }
            }
            line = stdin.next_line(), if stdin_open => match line {
                Ok(Some(l)) => {
                    cx.sim.t = now();
                    match command(&l, &mut node, &mut cx, &rx, &log, cfg.max_unstable) {
                        Some(reply) => println!("{reply}"),
                        None => break,
                    }
                }
                _ => stdin_open = false, // detached daemon: keep running, signals still work
            },
            Some((l, reply)) = reqs.recv() => {
                cx.sim.t = now();
                match command(&l, &mut node, &mut cx, &rx, &log, cfg.max_unstable) {
                    Some(r) => drop(reply.send(r.to_string())), // Err = client already gone
                    None => break,
                }
            }
            // a failed checkpoint (disk full, ...) is worth a warning, not the process
            _ = checkpoint.tick() => if let Err(e) = checkpoint_now(&node, &state, &mut log.borrow_mut()) {
                eprintln!("rfsa-daemon: checkpoint: {e}");
            },
            _ = &mut stop => break,
        }
    }
    checkpoint_now(&node, &state, &mut log.borrow_mut())?;
    eprintln!("rfsa-daemon: state flushed to {}", state.display());
    #[cfg(unix)]
    let _ = std::fs::remove_file(&cfg.socket);
    Ok(())
}

fn flush_durable<S: StateMachine>(node: &mut Node<S>, cx: &mut Ctx, log: &RefCell<wal::EventLog>) {
    for tx_id in node.new_xshard_acks.drain(..) {
        log.borrow_mut().xshard_ack(&tx_id);
        node.needs_wal_sync = true;
    }
    if node.needs_wal_sync {
        if let Err(e) = log.borrow_mut().sync() {
            eprintln!("rfsa-daemon: event log: {e}; stopping before exposing durable finality or ack");
            std::process::exit(1);
        }
        node.needs_wal_sync = false;
    }
    node.flush_pending(cx);
}

fn on_peer<S: StateMachine>(
    src: Option<usize>,
    msg: Msg,
    node: &mut Node<S>,
    cx: &mut Ctx,
    state: &Path,
    log: &RefCell<wal::EventLog>,
) {
    let snapshot = matches!(msg, Msg::Snapshot(_));
    node.on_msg(src, msg, cx);
    flush_durable(node, cx, log);
    // an installed snapshot replaces the node: the event log no longer matches it, so it must be
    // checkpointed now. If that fails, stop before anything is sent: replaying this log over the
    // old state.json is still exact, but its fold markers would apply to the wrong history
    if snapshot {
        if let Err(e) = checkpoint_now(node, state, &mut log.borrow_mut()) {
            eprintln!("rfsa-daemon: checkpoint after a snapshot: {e}; stopping");
            std::process::exit(1);
        }
    }
}

/// A client's payload as one of the application's operations, checked against the checkpoint and
/// re-serialized, so the event carries exactly what peers will parse; or why not.
fn op_payload<S: StateMachine>(p: &Value, base: &S, calm: bool, mono_keys: &BTreeSet<String>) -> Result<Value, String> {
    let op = S::Operation::deserialize(p).map_err(|e| format!("bad payload: {e}"))?;
    base.check(&op).map_err(|e| e.to_string())?;
    if calm && base.partition_key(&op).is_some_and(|k| mono_keys.contains(&k)) && !base.is_monotonic(&op) {
        return Err("non-monotonic op rejected on --mono-keys partition".into());
    }
    let v = serde_json::to_value(&op).map_err(|e| e.to_string())?;
    if v["op"] == "evict" {
        return Err("op \"evict\" is reserved for membership votes".into());
    }
    Ok(v)
}

/// One ingress command and its reply; None means shut down.
fn command<S: StateMachine>(
    line: &str,
    node: &mut Node<S>,
    cx: &mut Ctx,
    net: &UdpNet,
    log: &RefCell<wal::EventLog>,
    max_unstable: Option<usize>,
) -> Option<Value> {
    let Ok(c) = serde_json::from_str::<Value>(line) else {
        return Some(json!({"error": "not JSON"}));
    };
    Some(match c["cmd"].as_str() {
        Some("write") if node.joining.is_some() => json!({"error": "joining: not admitted yet, try again shortly"}),
        Some("write") if node.out.contains(&node.i) => json!({"error": "evicted: rejoining, try again shortly"}),
        Some("write") if max_unstable.is_some_and(|m| node.store.len() + node.pending.len() >= m) => {
            json!({"error": "busy: too many events not final yet (--max-unstable), try again shortly"})
        }
        Some("write") => match op_payload(&c["payload"], &node.ledger.base, node.calm, &node.mono_keys) {
            Ok(p) => {
                let id = node.emit(p, cx);
                flush_durable(node, cx, log);
                json!({"id": id})
            }
            Err(e) => json!({"error": e}),
        },
        Some("status") => match c["id"].as_str() {
            Some(id) => node.status(id),
            None => json!({"error": "status needs an event id"}),
        },
        Some("state") => {
            let mut tips: Vec<&String> = node.tips.iter().map(|t| &t.0).collect();
            tips.sort();
            json!({"state": node.state(), "checkpoint": node.ledger.base, "tips": tips,
                   "delivered": node.count, "unstable": node.ledger.live.len(),
                   "outbox": node.outbox.len(), "epoch": node.epoch,
                   "out": node.out, "id": node.joining.is_none().then_some(node.i), "peers": node.peers})
        }
        Some("block") => match serde_json::from_value::<HashSet<usize>>(c["peers"].clone()) {
            Ok(p) if p.iter().all(|&j| j < node.peers.len()) => {
                *net.blocked.borrow_mut() = p.into_iter().map(|j| node.peers[j].clone()).collect();
                json!({"ok": true})
            }
            _ => json!({"error": "peers must be a list of node ids"}),
        },
        Some("loss") => match c["rate"].as_f64() {
            Some(r) if (0.0..=1.0).contains(&r) => {
                net.loss.set(r);
                json!({"ok": true})
            }
            _ => json!({"error": "rate must be a number from 0 to 1"}),
        },
        Some("delay") => match (c["base_ms"].as_f64(), c["jitter_ms"].as_f64().or(Some(0.0))) {
            (Some(b), Some(j)) if b >= 0.0 && j >= 0.0 => {
                net.delay_ms.set((b, j));
                json!({"ok": true})
            }
            _ => json!({"error": "delay needs non-negative base_ms and optional jitter_ms"}),
        },
        Some("shutdown") => return None,
        _ => json!({"error": "unknown cmd"}),
    })
}

/// Save the whole node, then empty the event log it now covers. A crash in between only leaves
/// log entries the checkpoint already holds, which replay skips.
fn checkpoint_now<S: StateMachine>(node: &Node<S>, state: &Path, log: &mut wal::EventLog) -> io::Result<()> {
    save(node, state)?;
    log.truncate()
}

/// Write-then-rename, so a crash mid-flush leaves the previous state intact, with both the file
/// and the rename on disk before returning (the event log is emptied right after). On Unix the
/// file is owner-only (0600) like the socket: it holds application state. The rename carries the mode
/// over, so an older world-readable state.json is replaced by a private one on the next save.
fn save<S: StateMachine>(node: &Node<S>, path: &Path) -> io::Result<()> {
    use std::io::Write;
    let tmp = path.with_extension("json.tmp");
    let mut f = std::fs::File::create(&tmp)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        // after create, not via OpenOptions::mode: that only applies when the file is new, and a
        // crash can leave an old tmp behind
        f.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    }
    f.write_all(&serde_json::to_vec(node).map_err(io::Error::other)?)?;
    f.sync_all()?;
    drop(f);
    std::fs::rename(tmp, path)?;
    #[cfg(unix)] // the rename itself lives in the directory
    std::fs::File::open(path.parent().unwrap_or(Path::new(".")))?.sync_all()?;
    Ok(())
}
