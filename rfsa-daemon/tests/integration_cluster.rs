//! Three real daemon processes over loopback UDP: concurrent writes, a partition, sub-second
//! healing, and state that survives both a graceful shutdown and a hard kill.
mod common;

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
#[cfg(unix)]
use std::path::Path;
use std::thread::sleep;
use std::time::{Duration, Instant};

use common::{converge, setup, Daemon};
use rfsa_daemon::core::event::CausalEvent;
use rfsa_daemon::core::node::Msg;
use rfsa_daemon::net::{peer_key, seal_frame};
use serde_json::{json, Value};

#[test]
fn three_daemons_partition_and_heal() {
    let (peers, dirs) = setup("cluster", 3);
    let mut ds: Vec<Daemon> = (0..3).map(|i| Daemon::spawn(i, &peers, &dirs[i], &[])).collect();

    // concurrent conflicting writes: only one withdraw_if of 60 fits, every node agrees which
    ds[0].write("withdraw_if", "a", 60);
    ds[1].write("withdraw_if", "a", 60);
    ds[2].write("deposit", "b", 10);
    converge(&mut ds, 3, Duration::from_secs(2));
    assert_eq!(ds[0].state()["state"], json!({"a": 40, "b": 110}));

    // partition {0, 1} | {2}; both sides keep writing
    ds[0].block(&[2]);
    ds[1].block(&[2]);
    ds[2].block(&[0, 1]);
    ds[0].write("deposit", "a", 5);
    ds[2].write("withdraw", "b", 20);
    sleep(Duration::from_millis(300));
    let (s0, s2) = (ds[0].state(), ds[2].state());
    assert_eq!((&s0["delivered"], &s2["delivered"]), (&json!(4), &json!(4)), "partition leaked");
    assert_ne!(s0["state"], s2["state"]);

    // heal: frontier adverts expose the gap, sync closes it
    for d in &mut ds {
        d.block(&[]);
    }
    let took = converge(&mut ds, 5, Duration::from_secs(1));
    eprintln!("partition healed in {took:?}");
    assert_eq!(ds[0].state()["state"], json!({"a": 45, "b": 90}));

    // graceful shutdown flushes state; a restarted replica comes back with it
    for d in &mut ds {
        d.shutdown();
    }
    let mut r = Daemon::spawn(0, &peers, &dirs[0], &[]);
    let s = r.state();
    assert_eq!((&s["state"], &s["delivered"]), (&json!({"a": 45, "b": 90}), &json!(5)));
    r.shutdown();
}

#[test]
fn checkpoint_survives_a_crash() {
    let (peers, dirs) = setup("crash", 1);
    let mut d = Daemon::spawn(0, &peers, &dirs[0], &["--checkpoint", "100"]);
    d.write("deposit", "a", 7);
    sleep(Duration::from_millis(400)); // a few checkpoint periods
    d.child.kill().unwrap(); // no shutdown command, no flush
    d.child.wait().unwrap();
    #[cfg(unix)]
    let state = dirs[0].join("state.json");
    #[cfg(unix)]
    {
        // state holds balances: owner-only, and still so after an old world-readable state.json
        // and a world-readable tmp left by a crash
        assert_eq!(mode(&state), 0o600);
        std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o644)).unwrap();
        let tmp = state.with_extension("json.tmp");
        std::fs::write(&tmp, "{}").unwrap();
        std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o644)).unwrap();
    }
    let mut r = Daemon::spawn(0, &peers, &dirs[0], &[]);
    assert_eq!(r.state()["state"], json!({"a": 107, "b": 100}));
    r.shutdown();
    #[cfg(unix)]
    assert_eq!(mode(&state), 0o600);
}

/// What was final stays final across a crash: killed between checkpoints, right after its writes
/// folded, a node restarts with the same checkpoint and the same final answers, alone (its peers
/// down too, so nothing could fold again).
#[test]
fn final_answers_survive_a_crash_before_the_next_checkpoint() {
    let (peers, dirs) = setup("final", 2);
    let mut ds: Vec<Daemon> = (0..2).map(|i| Daemon::spawn(i, &peers, &dirs[i], &[])).collect();
    let ids: Vec<String> = (0..20).map(|k| ds[k % 2].write("deposit", "a", 1)).collect();
    let t0 = Instant::now();
    while ds[0].status(&ids[19])["stage"] != "final" {
        assert!(t0.elapsed() < Duration::from_secs(5), "never final");
        sleep(Duration::from_millis(5));
    }
    let checkpoint = ds[0].state()["checkpoint"].clone();
    for d in &mut ds {
        d.child.kill().unwrap(); // no shutdown, no checkpoint (the default is every 30 s)
        d.child.wait().unwrap();
    }
    let mut r = Daemon::spawn(0, &peers, &dirs[0], &[]);
    assert_eq!(r.state()["checkpoint"], checkpoint);
    assert_eq!(r.status(&ids[19]), json!({"stage": "final", "applied": true}));
    r.shutdown();
}

/// A node sent a snapshot must save it at once: its event log no longer matches. If that save
/// fails, it stops before anyone hears of the snapshot's answers (replaying the log's fold markers
/// over the old state would fold the wrong history); restarted with the disk fixed, it rejoins.
#[test]
fn a_node_that_cannot_save_a_snapshot_stops() {
    let (peers, dirs) = setup("savefail", 3);
    let flags = ["--evict", "300"];
    let mut ds: Vec<Daemon> = (0..3).map(|i| Daemon::spawn(i, &peers, &dirs[i], &flags)).collect();
    ds[0].block(&[2]);
    ds[1].block(&[2]);
    ds[2].block(&[0, 1]);
    ds[0].write("deposit", "a", 5);
    let t0 = Instant::now();
    while ds[0].state()["out"] != json!([2]) {
        assert!(t0.elapsed() < Duration::from_secs(5), "node 2 never voted out");
        sleep(Duration::from_millis(10));
    }
    let tmp = dirs[2].join("state.json.tmp");
    std::fs::create_dir(&tmp).unwrap(); // every save of node 2 now fails
    for d in &mut ds {
        d.block(&[]);
    }
    let t0 = Instant::now();
    let exit = loop {
        if let Some(s) = ds[2].child.try_wait().unwrap() {
            break s;
        }
        assert!(t0.elapsed() < Duration::from_secs(5), "node 2 kept running");
        sleep(Duration::from_millis(10));
    };
    assert_eq!(exit.code(), Some(1));
    std::fs::remove_dir(&tmp).unwrap();
    ds[2] = Daemon::spawn(2, &peers, &dirs[2], &flags);
    let t0 = Instant::now();
    loop {
        let s: Vec<Value> = ds.iter_mut().map(Daemon::state).collect();
        if s.iter().all(|x| x["out"] == json!([]) && x["checkpoint"] == json!({"a": 105, "b": 100})) {
            break;
        }
        assert!(t0.elapsed() < Duration::from_secs(10), "never rejoined: {s:#?}");
        sleep(Duration::from_millis(10));
    }
}

/// The loss command drops incoming peer messages (the soak test's packet loss where it can't use
/// netem): at rate 1 a node hears nothing; under 30% loss on every node the cluster still converges.
#[test]
fn injected_loss_drops_incoming_messages() {
    let (peers, dirs) = setup("loss", 3);
    let mut ds: Vec<Daemon> = (0..3).map(|i| Daemon::spawn(i, &peers, &dirs[i], &[])).collect();
    assert!(ds[0].loss(1.5)["error"].is_string());
    ds[2].loss(1.0);
    ds[0].write("deposit", "a", 5);
    sleep(Duration::from_millis(300));
    assert_eq!(ds[2].state()["delivered"], json!(0), "a dropped message got through");
    for d in &mut ds {
        assert_eq!(d.loss(0.3), json!({"ok": true}));
    }
    for k in 0..30 {
        ds[k % 3].write("deposit", "b", 1);
    }
    converge(&mut ds, 31, Duration::from_secs(5));
    assert_eq!(ds[1].state()["state"], json!({"a": 105, "b": 130}));
}

/// A node that crashes long before its next checkpoint, after its peer has already folded (filed
/// away) events the node never saved, must still catch up when it restarts.
#[test]
fn crashed_node_catches_up_after_peers_fold() {
    let (peers, dirs) = setup("rejoin", 2);
    let never = ["--checkpoint", "600000"];
    let mut ds: Vec<Daemon> = (0..2).map(|i| Daemon::spawn(i, &peers, &dirs[i], &never)).collect();
    ds[0].write("deposit", "a", 5);
    ds[1].write("deposit", "b", 3);
    converge(&mut ds, 2, Duration::from_secs(2));
    sleep(Duration::from_millis(300)); // a few adverts and compactions: both events become stable
    assert_eq!(ds[1].state()["checkpoint"], json!({"a": 105, "b": 103}), "peer hasn't folded yet");

    ds[0].child.kill().unwrap(); // hard crash, and no checkpoint was ever written
    ds[0].child.wait().unwrap();
    ds[0] = Daemon::spawn(0, &peers, &dirs[0], &never);
    ds[1].write("deposit", "a", 1);
    ds[0].write("deposit", "b", 1);
    converge(&mut ds, 4, Duration::from_secs(2));
    assert_eq!(ds[0].state()["state"], json!({"a": 106, "b": 104}));
}

/// With --evict, a node cut off past the timeout is voted out: the other two keep finalizing, its
/// writes from the cut-off stretch are dropped, and on heal it rejoins from a snapshot.
#[test]
fn offline_node_is_evicted_and_rejoins() {
    let (peers, dirs) = setup("evict", 3);
    let mut ds: Vec<Daemon> = (0..3).map(|i| Daemon::spawn(i, &peers, &dirs[i], &["--evict", "300"])).collect();
    ds[0].block(&[2]);
    ds[1].block(&[2]);
    ds[2].block(&[0, 1]);
    let cut_off: Vec<String> = (0..10).map(|_| ds[2].write("withdraw", "a", 50)).collect(); // never counts:
    // node 2 is evicted before anyone sees these
    for _ in 0..2500 {
        ds[0].write("deposit", "a", 2);
        ds[1].write("withdraw_if", "b", 3); // 33 fit
    }
    let until = |ds: &mut [Daemon], ok: &dyn Fn(&[Value]) -> bool| {
        let t0 = Instant::now();
        loop {
            let s: Vec<Value> = ds.iter_mut().map(Daemon::state).collect();
            if ok(&s) {
                return;
            }
            assert!(t0.elapsed() < Duration::from_secs(10), "stuck: {:#}", json!(s.iter().map(|x| [&x["epoch"], &x["out"], &x["checkpoint"]]).collect::<Vec<_>>()));
            sleep(Duration::from_millis(5));
        }
    };
    // 0 and 1 vote node 2 out and fold everything without it
    until(&mut ds[..2], &|s| s.iter().all(|x| x["out"] == json!([2]) && x["checkpoint"] == json!({"a": 5100, "b": 1})));

    for d in &mut ds {
        d.block(&[]);
    }
    until(&mut ds, &|s| s.iter().all(|x| x["epoch"] == 2 && x["out"] == json!([]) && x["state"] == s[0]["state"]));
    let s2 = ds[2].state();
    assert_eq!(s2["state"], json!({"a": 5100, "b": 1}));
    assert_eq!(ds[2].status(&cut_off[0]), json!({"stage": "voided", "applied": false})); // its client hears so
    assert!(s2["delivered"].as_u64().unwrap() >= 5000);
    ds[2].write("deposit", "b", 1); // readmitted: its writes count again
    until(&mut ds, &|s| s.iter().all(|x| x["checkpoint"] == json!({"a": 5100, "b": 2})));
}

/// A fourth node joins a running 3-node cluster with --join: refused writes until admitted, then
/// node 3 everywhere, starting from a snapshot, and still node 3 after a restart from its own
/// state.json.
#[test]
fn new_node_joins_a_running_cluster() {
    let (peers, dirs) = setup("join", 4);
    let addrs: Vec<&str> = peers.split(',').collect();
    let founders = addrs[..3].join(",");
    let mut ds: Vec<Daemon> = (0..3).map(|i| Daemon::spawn(i, &founders, &dirs[i], &[])).collect();
    for k in 0..3000 {
        ds[k % 3].write("deposit", "a", 1);
    }
    let joiner = ["--listen", addrs[3], "--join", addrs[0]];
    ds.push(Daemon::spawn_args(&joiner, &dirs[3]));
    let r = ds[3].cmd(json!({"cmd": "write", "payload": {"op": "deposit", "acct": "b", "amt": 5}}));
    assert!(r["error"].as_str().is_some_and(|e| e.starts_with("joining")), "{r}");

    let until = |ds: &mut [Daemon], ok: &dyn Fn(&[Value]) -> bool| {
        let t0 = Instant::now();
        loop {
            let s: Vec<Value> = ds.iter_mut().map(Daemon::state).collect();
            if ok(&s) {
                return;
            }
            let brief: Vec<_> = s.iter().map(|x| [&x["id"], &x["epoch"], &x["delivered"], &x["checkpoint"]]).collect();
            assert!(t0.elapsed() < Duration::from_secs(10), "stuck: {:#}", json!(brief));
            sleep(Duration::from_millis(5));
        }
    };
    let all4 = json!(addrs);
    until(&mut ds, &|s| s.iter().all(|x| x["epoch"] == 1 && x["peers"] == all4) && s[3]["id"] == 3);
    ds[3].write("deposit", "b", 5); // admitted: its writes count
    ds[1].write("deposit", "b", 1);
    let done = json!({"a": 3100, "b": 106});
    until(&mut ds, &|s| s.iter().all(|x| x["checkpoint"] == done && x["state"] == done));

    ds[3].shutdown();
    ds[3] = Daemon::spawn_args(&joiner, &dirs[3]); // --join is ignored once state.json exists
    ds[3].write("withdraw", "a", 100);
    let done = json!({"a": 3000, "b": 106});
    until(&mut ds, &|s| s.iter().all(|x| x["checkpoint"] == done) && s[3]["id"] == 3);
}

/// A tentative answer can change, and `status` says so: both sides of a split take the same funds
/// with withdraw_if, both are told "applied", and after the heal exactly one of them is final.
#[test]
fn status_shows_a_tentative_answer_reversed_after_a_heal() {
    let (peers, dirs) = setup("status", 3);
    let mut ds: Vec<Daemon> = (0..3).map(|i| Daemon::spawn(i, &peers, &dirs[i], &[])).collect();
    ds[0].block(&[2]);
    ds[1].block(&[2]);
    ds[2].block(&[0, 1]);
    let w0 = ds[0].write("withdraw_if", "a", 80);
    let w2 = ds[2].write("withdraw_if", "a", 80);
    let tentative = json!({"stage": "tentative", "applied": true});
    assert_eq!((ds[0].status(&w0), ds[2].status(&w2)), (tentative.clone(), tentative));
    for d in &mut ds {
        d.block(&[]);
    }
    converge(&mut ds, 2, Duration::from_secs(2));
    let t0 = Instant::now();
    let finals = loop {
        let f: Vec<Value> = [&w0, &w2].iter().map(|w| ds[1].status(w)).collect();
        if f.iter().all(|s| s["stage"] == "final") {
            break f;
        }
        assert!(t0.elapsed() < Duration::from_secs(5), "not final: {f:?}");
        sleep(Duration::from_millis(5));
    };
    let applied: Vec<bool> = finals.iter().map(|s| s["applied"].as_bool().unwrap()).collect();
    assert_eq!(applied.iter().filter(|&&a| a).count(), 1, "{finals:?}"); // one was reversed
    assert_eq!(ds[1].state()["checkpoint"], json!({"a": 20, "b": 100}));
}

/// A node dies for good: with --evict and --retire the other two vote it out, then retire it (its
/// address leaves `peers`), and a fresh machine at the same address joins as a new node, id 3.
#[test]
fn dead_node_is_retired_and_its_address_rejoins_as_a_new_node() {
    let (peers, dirs) = setup("retire", 4);
    let addrs: Vec<&str> = peers.split(',').collect();
    let founders = addrs[..3].join(",");
    let flags = ["--evict", "300", "--retire", "300"];
    let mut ds: Vec<Daemon> = (0..3).map(|i| Daemon::spawn(i, &founders, &dirs[i], &flags)).collect();
    for k in 0..30 {
        ds[k % 3].write("deposit", "a", 1);
    }
    converge(&mut ds, 30, Duration::from_secs(2));
    drop(ds.pop()); // node 2 is killed, and its disk is lost

    let until = |ds: &mut [Daemon], ok: &dyn Fn(&[Value]) -> bool| {
        let t0 = Instant::now();
        loop {
            let s: Vec<Value> = ds.iter_mut().map(Daemon::state).collect();
            if ok(&s) {
                return;
            }
            let brief: Vec<_> = s.iter().map(|x| [&x["id"], &x["epoch"], &x["out"], &x["peers"]]).collect();
            assert!(t0.elapsed() < Duration::from_secs(10), "stuck: {:#}", json!(brief));
            sleep(Duration::from_millis(5));
        }
    };
    let retired = json!([addrs[0], addrs[1], ""]);
    until(&mut ds, &|s| s.iter().all(|x| x["peers"] == retired && x["out"] == json!([2])));

    let _ = std::fs::remove_dir_all(&dirs[2]);
    ds.push(Daemon::spawn_args(&[["--listen", addrs[2], "--join", addrs[0]].as_slice(), &flags].concat(), &dirs[2]));
    until(&mut ds, &|s| s.iter().all(|x| x["peers"].as_array().is_some_and(|p| p.len() == 4)) && s[2]["id"] == 3);
    ds[2].write("deposit", "b", 5);
    let done = json!({"a": 130, "b": 105});
    until(&mut ds, &|s| s.iter().all(|x| x["checkpoint"] == done));
}

/// The same engine running another application, the key-value register (--app kv): racing cas on
/// one key pick the same winner everywhere, a partition's tentative outcome is reversed on heal,
/// a fourth node joins from the register's snapshot, and a bank payload is refused.
#[test]
fn kv_register_races_partitions_and_joins() {
    let (peers, dirs) = setup("kv", 4);
    let addrs: Vec<&str> = peers.split(',').collect();
    let kv = ["--app", "kv"];
    let mut ds: Vec<Daemon> = (0..3).map(|i| Daemon::spawn(i, &addrs[..3].join(","), &dirs[i], &kv)).collect();
    let put = |d: &mut Daemon, op: Value| {
        let r = d.cmd(json!({"cmd": "write", "payload": op}));
        assert!(r["id"].is_string(), "{r}");
    };
    // all three claim "leader" at once: node 0's claim comes first in canonical order wherever
    // the claims are concurrent, and every later claim expects the key absent
    for (i, d) in ds.iter_mut().enumerate() {
        put(d, json!({"op": "cas", "key": "leader", "expect": null, "val": format!("n{i}")}));
    }
    converge(&mut ds, 3, Duration::from_secs(2));
    assert_eq!(ds[2].state()["state"], json!({"leader": "n0"}));

    // split {0, 1} | {2}: both sides write "x" on the same frontier, so at the same height
    ds[0].block(&[2]);
    ds[1].block(&[2]);
    ds[2].block(&[0, 1]);
    put(&mut ds[0], json!({"op": "put", "key": "x", "val": "a"}));
    put(&mut ds[2], json!({"op": "cas", "key": "x", "expect": null, "val": "b"}));
    assert_eq!(ds[2].state()["state"]["x"], "b"); // tentative: node 2 hasn't seen the put
    for d in &mut ds {
        d.block(&[]);
    }
    converge(&mut ds, 5, Duration::from_secs(2));
    let want = json!({"leader": "n0", "x": "a"}); // author 0 first: put, then the cas fails
    assert_eq!(ds[2].state()["state"], want);

    ds.push(Daemon::spawn_args(&["--listen", addrs[3], "--join", addrs[0], "--app", "kv"], &dirs[3]));
    let t0 = Instant::now();
    while ds[3].state()["id"] != 3 || ds[3].state()["state"] != want {
        assert!(t0.elapsed() < Duration::from_secs(10), "joiner stuck: {}", ds[3].state());
        sleep(Duration::from_millis(5));
    }
    let r = ds[3].cmd(json!({"cmd": "write", "payload": {"op": "deposit", "acct": "a", "amt": 1}}));
    assert!(r["error"].as_str().is_some_and(|e| e.starts_with("bad payload")), "{r}");
    put(&mut ds[3], json!({"op": "put", "key": "y", "val": "z"}));
    converge(&mut ds, 9, Duration::from_secs(2)); // 6 writes and the 3 votes admitting node 3
    assert_eq!(ds[0].state()["state"]["y"], "z");
}

/// Peer traffic needs the cluster key: a node with another key neither hears nor is heard, an
/// unsealed hello and a --join with the wrong key admit no one, and no key at all won't start.
#[test]
fn peers_without_the_key_are_ignored() {
    let (peers, dirs) = setup("auth", 4);
    let addrs: Vec<&str> = peers.split(',').collect();
    let founders = addrs[..3].join(",");
    let wrong = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/common/wrong.key");
    let other = ["--key-file", wrong];
    let mut ds: Vec<Daemon> =
        (0..3).map(|i| Daemon::spawn(i, &founders, &dirs[i], if i == 2 { &other } else { &[] })).collect();
    ds[0].write("deposit", "a", 1);
    ds[2].write("deposit", "b", 1);
    // a stranger's hello is the one message a node takes from a non-member: unsealed, it's dropped
    let raw = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let hello = json!({"Hello": raw.local_addr().unwrap().to_string()}).to_string();
    raw.send_to(hello.as_bytes(), addrs[0]).unwrap();
    let joiner = ["--listen", addrs[3], "--join", addrs[0], "--key-file", wrong];
    let mut j = Daemon::spawn_args(&joiner, &dirs[3]);
    sleep(Duration::from_millis(1500));

    let s: Vec<Value> = ds.iter_mut().map(Daemon::state).collect();
    assert_eq!(s[0]["state"], json!({"a": 101, "b": 100}), "node 2's write got through");
    assert_eq!(s[1]["state"], s[0]["state"]);
    assert_eq!(s[2]["state"], json!({"a": 100, "b": 101}), "node 0's write reached node 2");
    for x in &s {
        assert_eq!(x["peers"], json!(addrs[..3]), "someone was admitted");
        assert_eq!(x["epoch"], 0);
    }
    assert_eq!(j.state()["id"], Value::Null, "joined without the key");
    j.shutdown();

    // the same node with the right key catches up, so the silence above was the key
    ds[2].shutdown();
    ds[2] = Daemon::spawn(2, &founders, &dirs[2], &[]);
    converge(&mut ds, 2, Duration::from_secs(2));

    let out = std::process::Command::new(env!("CARGO_BIN_EXE_rfsa-daemon"))
        .args(["--id", "0", "--peers", addrs[0], "--data", dirs[0].to_str().unwrap(), "--accounts", "a=1"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2), "started without --key-file");
}

/// --max-unstable: cut off from its only peer nothing becomes final, so after 3 writes the node
/// refuses more instead of growing; on heal the backlog folds and writes are accepted again.
#[test]
fn backlog_cap_refuses_writes_until_final() {
    let (peers, dirs) = setup("cap", 2);
    let cap = ["--max-unstable", "3"];
    let mut ds: Vec<Daemon> = (0..2).map(|i| Daemon::spawn(i, &peers, &dirs[i], &cap)).collect();
    ds[0].block(&[1]);
    ds[1].block(&[0]);
    for _ in 0..3 {
        ds[0].write("deposit", "a", 1);
    }
    let r = ds[0].cmd(json!({"cmd": "write", "payload": {"op": "deposit", "acct": "a", "amt": 1}}));
    assert!(r["error"].as_str().is_some_and(|e| e.starts_with("busy")), "{r}");
    ds[0].block(&[]);
    ds[1].block(&[]);
    let t0 = Instant::now();
    while ds[0].state()["checkpoint"] != json!({"a": 103, "b": 100}) {
        assert!(t0.elapsed() < Duration::from_secs(5), "never folded: {}", ds[0].state());
        sleep(Duration::from_millis(5));
    }
    ds[0].write("deposit", "a", 1);
}

/// The test plays node 1 over UDP: it sends node 0 an event, node 0 crashes (hard kill), restarts,
/// and gets the identical datagram again. It must be recognised as a duplicate, not applied twice,
/// and node 0's own sequence numbers and per-author table must carry on where they were. Once
/// recovered from the event log alone (no checkpoint yet), once from a checkpoint.
#[test]
fn duplicate_event_after_crash_is_not_reapplied() {
    for (name, checkpoint) in [("dup-log", "600000"), ("dup-ckpt", "100")] {
        let (peers, dirs) = setup(name, 2);
        let addrs: Vec<&str> = peers.split(',').collect();
        let node1 = std::net::UdpSocket::bind(addrs[1]).unwrap();
        let ev = CausalEvent::new(1, 1, 1, vec![], json!({"op": "deposit", "acct": "a", "amt": 5}));
        let json = serde_json::to_vec(&Msg::Event(ev)).unwrap();
        let key = peer_key(std::fs::read_to_string(common::KEY).unwrap().trim().as_bytes());
        // sealed like a real peer's; each send is a new packet (a retransmit), so only the event's id
        // can catch the duplicate: the replay guard is per packet and forgotten at a restart
        let dgram = |pkt: u64| seal_frame(&key, addrs[1], 1, pkt, &json);
        let args = ["--checkpoint", checkpoint];
        let mut d = Daemon::spawn(0, &peers, &dirs[0], &args);
        d.write("deposit", "b", 1); // node 0's own seq 1
        node1.send_to(&dgram(1), addrs[0]).unwrap();
        let t0 = Instant::now();
        while d.state()["delivered"] != 2 {
            assert!(t0.elapsed() < Duration::from_secs(2), "{name}: event never delivered");
            sleep(Duration::from_millis(5));
        }
        sleep(Duration::from_millis(300)); // a few adverts (the log is synced before each) or checkpoints
        d.child.kill().unwrap();
        d.child.wait().unwrap();

        let mut d = Daemon::spawn(0, &peers, &dirs[0], &args);
        assert_eq!(d.state()["state"], json!({"a": 105, "b": 101}), "{name}: lost in the crash");
        for pkt in 2..5 {
            node1.send_to(&dgram(pkt), addrs[0]).unwrap(); // late retransmits of the same event
        }
        d.write("deposit", "b", 1); // node 0's own seq 2
        sleep(Duration::from_millis(200));
        let s = d.state();
        assert_eq!((&s["state"], &s["delivered"]), (&json!({"a": 105, "b": 102}), &json!(3)), "{name}: {s}");
        d.shutdown();
        let saved: Value = serde_json::from_slice(&std::fs::read(dirs[0].join("state.json")).unwrap()).unwrap();
        assert_eq!((&saved["seq"], &saved["top"]), (&json!(2), &json!({"0": 2, "1": 1})), "{name}");
    }
}

#[cfg(unix)]
fn mode(p: &Path) -> u32 {
    std::fs::metadata(p).unwrap().permissions().mode() & 0o777
}
