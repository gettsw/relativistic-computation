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
/// writes from the cut-off stretch are dropped, and on heal it rejoins from a snapshot. 5,000
/// events make that snapshot several hundred KB, too big for a datagram: it must go over TCP.
#[test]
fn offline_node_is_evicted_and_rejoins() {
    let (peers, dirs) = setup("evict", 3);
    let mut ds: Vec<Daemon> = (0..3).map(|i| Daemon::spawn(i, &peers, &dirs[i], &["--evict", "300"])).collect();
    ds[0].block(&[2]);
    ds[1].block(&[2]);
    ds[2].block(&[0, 1]);
    for _ in 0..10 {
        ds[2].write("withdraw", "a", 50); // never counts: node 2 is evicted before anyone sees it
    }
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
    assert!(s2["delivered"].as_u64().unwrap() >= 5000);
    ds[2].write("deposit", "b", 1); // readmitted: its writes count again
    until(&mut ds, &|s| s.iter().all(|x| x["checkpoint"] == json!({"a": 5100, "b": 2})));
}

/// A fourth node joins a running 3-node cluster with --join: refused writes until admitted, then
/// node 3 everywhere, starting from a snapshot too big for a datagram (so it comes over TCP), and
/// still node 3 after a restart from its own state.json.
#[test]
fn new_node_joins_a_running_cluster() {
    let (peers, dirs) = setup("join", 4);
    let addrs: Vec<&str> = peers.split(',').collect();
    let founders = addrs[..3].join(",");
    let mut ds: Vec<Daemon> = (0..3).map(|i| Daemon::spawn(i, &founders, &dirs[i], &[])).collect();
    for k in 0..3000 {
        ds[k % 3].write("deposit", "a", 1); // ~100 KB of delivered ids for the snapshot to carry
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
        let dgram = serde_json::to_vec(&Msg::Event(ev)).unwrap();
        let args = ["--checkpoint", checkpoint];
        let mut d = Daemon::spawn(0, &peers, &dirs[0], &args);
        d.write("deposit", "b", 1); // node 0's own seq 1
        node1.send_to(&dgram, addrs[0]).unwrap();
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
        for _ in 0..3 {
            node1.send_to(&dgram, addrs[0]).unwrap(); // late retransmits of the same event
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
