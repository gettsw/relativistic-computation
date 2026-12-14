//! Real-daemon proofs of CALM fast-finality and Causal Sharding on `rfsa-daemon`, covering:
//!   1. WAL crash safety for --calm fast-folding
//!   2. Partition finality + zero unstable replay buffer under 3v2 split + 10% UDP loss
//!   3. Shared-key deposit fast-ack alongside tentative withdraw_if
//!   4. Daemon-native cross-shard outbox, HMAC-authenticated XShardCredit/Ack, WAL crash retry & dedup
//!   5. Global vs. 3-node Sharded daemons under realistic WAN delay (20ms + 15ms jitter) + 5% loss
//!
//! Run with:
//!   cargo test --release --test calm_sharding_proof -- --nocapture --test-threads 1
mod common;

use std::thread::sleep;
use std::time::{Duration, Instant};

use common::{converge, setup, Daemon};
use serde_json::{json, Value};

fn pct(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return f64::NAN;
    }
    let idx = ((p / 100.0 * sorted.len() as f64).ceil() as usize).clamp(1, sorted.len()) - 1;
    sorted[idx]
}

fn sum_balances(state: &Value) -> i64 {
    state.as_object().unwrap().values().map(|v| v.as_i64().unwrap()).sum()
}

#[test]
fn calm_crash_and_wal_replay() {
    let (peers, dirs) = setup("calm-crash", 2);
    let flags = ["--accounts", "m0=1000,x0=1000", "--calm", "--mono-keys", "m0"];
    let mut d0 = Daemon::spawn(0, &peers, &dirs[0], &flags);
    let mut d1 = Daemon::spawn(1, &peers, &dirs[1], &flags);

    d0.block(&[1]);
    d1.block(&[0]);
    let id1 = d0.write("deposit", "m0", 25);
    assert_eq!(d0.status(&id1), json!({"stage": "final", "applied": true}));
    assert_eq!(d0.state()["checkpoint"]["m0"], json!(1025));

    d0.child.kill().unwrap();
    d0.child.wait().unwrap();

    let mut d0 = Daemon::spawn(0, &peers, &dirs[0], &flags);
    assert_eq!(d0.state()["checkpoint"]["m0"], json!(1025), "replayed m0 must apply exactly once");
    assert_eq!(d0.status(&id1), json!({"stage": "final", "applied": true}));

    d0.block(&[]);
    d1.block(&[]);
    let id2 = d1.write("deposit", "m0", 10);
    let mut ds = [d0, d1];
    converge(&mut ds, 2, Duration::from_secs(3));
    assert_eq!(ds[0].state()["state"]["m0"], json!(1035));
    assert_eq!(ds[1].status(&id2), json!({"stage": "final", "applied": true}));
    for d in &mut ds {
        d.shutdown();
    }
}

#[test]
fn calm_partition_finality_and_zero_unstable_replay() {
    let accts = "m0=1000,m1=1000,x0=1000,x1=1000";

    for is_calm in [false, true] {
        let label = if is_calm { "calm" } else { "baseline" };
        let (peers, dirs) = setup(&format!("calm-{label}"), 5);
        let extra: Vec<&str> = if is_calm {
            vec!["--accounts", accts, "--calm", "--mono-keys", "m0,m1"]
        } else {
            vec!["--accounts", accts]
        };
        let mut ds: Vec<Daemon> = (0..5).map(|i| Daemon::spawn(i, &peers, &dirs[i], &extra)).collect();

        if is_calm {
            let err = ds[0].cmd(json!({
                "cmd": "write",
                "payload": {"op": "withdraw_if", "acct": "m0", "amt": 10}
            }));
            assert!(err.get("error").is_some(), "expected schema rejection on mono-key: {err}");
        }

        for d in &mut ds[0..3] {
            d.block(&[3, 4]);
            d.loss(0.10);
        }
        for d in &mut ds[3..5] {
            d.block(&[0, 1, 2]);
            d.loss(0.10);
        }

        let mut mono_ids = Vec::new();
        let mut mixed_ids = Vec::new();
        let mut mono_lats_ms = Vec::new();
        let t_split = Instant::now();
        for k in 0..50usize {
            let n_idx = k % 5;
            let acct_m = if k % 2 == 0 { "m0" } else { "m1" };
            let t0 = Instant::now();
            let id_m = ds[n_idx].write("deposit", acct_m, 10);
            let st_m = ds[n_idx].status(&id_m);
            if st_m["stage"] == "final" {
                mono_lats_ms.push(t0.elapsed().as_secs_f64() * 1000.0);
            }
            mono_ids.push((n_idx, id_m));

            let acct_x = if k % 2 == 0 { "x0" } else { "x1" };
            let op_x = if k % 3 == 0 { "deposit" } else { "withdraw_if" };
            let id_x = ds[n_idx].write(op_x, acct_x, 25);
            mixed_ids.push((n_idx, id_x));
        }

        sleep(Duration::from_millis(250));
        let mut mono_final_during_split = 0usize;
        for &(n_idx, ref id) in &mono_ids {
            if ds[n_idx].status(id)["stage"] == "final" {
                mono_final_during_split += 1;
            }
        }
        let max_unstable_during_split = ds.iter_mut().map(|d| d.state()["unstable"].as_u64().unwrap()).max().unwrap();
        let split_ckpt_sum: i64 = ds[0].state()["checkpoint"].as_object().unwrap()
            .iter().filter(|(k, _)| k.starts_with('m')).map(|(_, v)| v.as_i64().unwrap()).sum();

        for d in &mut ds {
            d.block(&[]);
            d.loss(0.0);
        }
        converge(&mut ds, 100, Duration::from_secs(5));

        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let all_final = mono_ids.iter().chain(mixed_ids.iter()).all(|(n_idx, id)| {
                ds[*n_idx].status(id)["stage"] == "final"
            });
            if all_final {
                break;
            }
            assert!(Instant::now() < deadline, "{label}: ops did not finalize after heal");
            sleep(Duration::from_millis(10));
        }
        let total_heal_ms = t_split.elapsed().as_secs_f64() * 1000.0;
        let final_state = ds[0].state()["state"].clone();
        assert_eq!(sum_balances(&json!({"m0": final_state["m0"], "m1": final_state["m1"]})), 2500);

        mono_lats_ms.sort_by(|a, b| a.partial_cmp(b).unwrap());
        eprintln!(
            "[EXP-CALM {label:8}] split_mono_final={mono_final_during_split}/50 | \
             split_ckpt_m_sum={split_ckpt_sum} | max_unstable_split={max_unstable_during_split} | \
             mono_ack_final p50/p99={:.3}/{:.3} ms | total_until_all_final={total_heal_ms:.1} ms",
            pct(&mono_lats_ms, 50.0),
            pct(&mono_lats_ms, 99.0),
        );

        if is_calm {
            assert_eq!(mono_final_during_split, 50);
            assert!(max_unstable_during_split <= 50);
            assert!(split_ckpt_sum > 2000);
        } else {
            assert_eq!(mono_final_during_split, 0);
        }

        for d in &mut ds {
            d.shutdown();
        }
    }
}

#[test]
fn calm_shared_key_op_ack_and_convergence() {
    let (peers, dirs) = setup("calm-shared", 3);
    let mut ds: Vec<Daemon> = (0..3)
        .map(|i| Daemon::spawn(i, &peers, &dirs[i], &["--accounts", "a=100,b=100", "--calm"]))
        .collect();

    ds[0].block(&[2]);
    ds[1].block(&[2]);
    ds[2].block(&[0, 1]);

    let dep_id = ds[0].write("deposit", "a", 50);
    let wd_id = ds[2].write("withdraw_if", "a", 120);
    assert_eq!(ds[0].status(&dep_id), json!({"stage": "final", "applied": true}));
    assert_eq!(ds[2].status(&wd_id)["stage"], json!("tentative"));

    for d in &mut ds {
        d.block(&[]);
    }
    converge(&mut ds, 2, Duration::from_secs(3));
    let s0 = ds[0].state()["state"].clone();
    assert_eq!(s0, ds[1].state()["state"]);
    assert_eq!(s0, ds[2].state()["state"]);
    eprintln!("[EXP-SHARED-ACK] converged state across 3 daemons: {s0}");
    for d in &mut ds {
        d.shutdown();
    }
}

#[test]
fn daemon_native_xshard_outbox_and_crash_recovery() {
    let (p0, d0) = setup("xs-c0", 3);
    let (p1, d1) = setup("xs-c1", 3);
    let p1_vec: Vec<String> = p1.split(',').map(str::to_string).collect();

    let mut s0: Vec<Daemon> = (0..3)
        .map(|i| Daemon::spawn(i, &p0, &d0[i], &["--accounts", "s0=1000", "--calm"]))
        .collect();
    let mut s1: Vec<Daemon> = (0..3)
        .map(|i| Daemon::spawn(i, &p1, &d1[i], &["--accounts", "s1=1000", "--calm", "--mono-keys", "s1"]))
        .collect();

    // Cut Shard 1 incoming packets completely while Shard 0 folds the cross-shard debit,
    // so s0[0] enters its outbox and gets hard-killed BEFORE any XShardAck can return!
    for d in &mut s1 {
        d.loss(1.0);
    }

    let r = s0[0].cmd(json!({
        "cmd": "write",
        "payload": {
            "op": "withdraw_if",
            "acct": "s0",
            "amt": 150,
            "xshard": {"to": p1_vec, "acct": "s1"}
        }
    }));
    let tx_id = r["id"].as_str().unwrap().to_string();
    let deadline = Instant::now() + Duration::from_secs(3);
    while s0[0].status(&tx_id)["stage"] != "final" {
        assert!(Instant::now() < deadline, "s0 did not finalize debit");
        sleep(Duration::from_millis(5));
    }
    assert_eq!(s0[0].state()["state"]["s0"], json!(850));
    assert_eq!(s1[0].state()["state"]["s1"], json!(1000), "s1 must not have received credit yet");

    // Hard-kill s0[0] BEFORE checkpoint and BEFORE ACK, then restart from WAL and restore s1 network
    s0[0].child.kill().unwrap();
    s0[0].child.wait().unwrap();
    for d in &mut s1 {
        d.loss(0.05);
        d.delay(10.0, 5.0);
    }
    s0[0] = Daemon::spawn(0, &p0, &d0[0], &["--accounts", "s0=1000", "--calm"]);

    // Wait for restarted s0[0] to replay Folded -> re-enqueue outbox -> retry XShardCredit -> s1 delivers
    let s1_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let sts: Vec<Value> = s1.iter_mut().map(Daemon::state).collect();
        if sts.iter().all(|x| x["state"]["s1"] == json!(1150) && x["state"] == sts[0]["state"] && x["tips"] == sts[0]["tips"] && x["unstable"] == 0) {
            break;
        }
        assert!(Instant::now() < s1_deadline, "s1 did not converge on 1150: {sts:#?}");
        sleep(Duration::from_millis(5));
    }
    assert_eq!(s0[0].state()["state"]["s0"], json!(850));
    assert_eq!(s1[0].state()["state"]["s1"], json!(1150));

    // Also test idempotency: wait extra heartbeats to verify retries never double-credit
    sleep(Duration::from_millis(200));
    assert_eq!(s1[0].state()["state"]["s1"], json!(1150), "duplicate credit must be ignored");
    eprintln!("[EXP-XSHARD-CRASH] WAL replay + outbox retry + dedup verified: s0=850, s1=1150 (sum=2000)");

    for d in &mut s0 {
        d.shutdown();
    }
    for d in &mut s1 {
        d.shutdown();
    }
}

#[test]
fn xshard_author_permanent_death_failover() {
    let (p0, d0) = setup("xs-perm-c0", 3);
    let (p1, d1) = setup("xs-perm-c1", 3);
    let p1_vec: Vec<String> = p1.split(',').map(str::to_string).collect();

    let mut s0: Vec<Daemon> = (0..3)
        .map(|i| Daemon::spawn(i, &p0, &d0[i], &["--accounts", "s0=1000", "--calm"]))
        .collect();
    let mut s1: Vec<Daemon> = (0..3)
        .map(|i| Daemon::spawn(i, &p1, &d1[i], &["--accounts", "s1=1000", "--calm", "--mono-keys", "s1"]))
        .collect();

    // Block all deliveries to Shard 1 until all Shard 0 replicas compact the cross-shard debit.
    for d in &mut s1 {
        d.loss(1.0);
    }
    let r = s0[0].cmd(json!({
        "cmd": "write",
        "payload": {
            "op": "withdraw_if",
            "acct": "s0",
            "amt": 150,
            "xshard": {"to": p1_vec, "acct": "s1"}
        }
    }));
    let tx_id = r["id"].as_str().unwrap().to_string();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let ready = s0.iter_mut().all(|d| {
            let st = d.state();
            st["delivered"] == 1 && st["unstable"] == 0 && st["state"]["s0"] == 850
        });
        if ready {
            break;
        }
        assert!(Instant::now() < deadline, "s0 did not compact cross-shard debit");
        sleep(Duration::from_millis(10));
    }
    assert_eq!(s0[0].status(&tx_id)["stage"], json!("final"));
    assert_eq!(s1[0].state()["state"]["s1"], json!(1000));

    // Permanently kill the debit's author (s0[0]) WITHOUT restarting it!
    s0[0].child.kill().unwrap();
    s0[0].child.wait().unwrap();
    let mut surviving_s0 = s0.split_off(1);
    drop(s0);

    // Restore Shard 1 network with delay + loss: backup s0[1] / s0[2] must deliver credit.
    for d in &mut s1 {
        d.loss(0.05);
        d.delay(10.0, 5.0);
    }
    let s1_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let sts: Vec<Value> = s1.iter_mut().map(Daemon::state).collect();
        if sts.iter().all(|x| x["state"]["s1"] == json!(1150) && x["state"] == sts[0]["state"] && x["tips"] == sts[0]["tips"] && x["unstable"] == 0) {
            break;
        }
        assert!(Instant::now() < s1_deadline, "s1 did not converge on 1150: {sts:#?}");
        sleep(Duration::from_millis(5));
    }
    let ack_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if surviving_s0.iter_mut().all(|d| d.state()["outbox"] == 0) {
            break;
        }
        assert!(Instant::now() < ack_deadline, "surviving Shard 0 peers did not clear outbox");
        sleep(Duration::from_millis(10));
    }
    sleep(Duration::from_millis(250));
    for d in &mut s1 {
        assert_eq!(d.state()["state"]["s1"], json!(1150), "backup failover must credit exactly once");
    }
    eprintln!("[EXP-XSHARD-FAILOVER] permanent author death survived: s0=850, s1=1150 (outbox=0 on survivors)");
    for d in &mut surviving_s0 {
        d.shutdown();
    }
    for d in &mut s1 {
        d.shutdown();
    }
}

#[test]
fn xshard_joiner_survives_compacted_retries() {
    let (p0, d0) = setup("xs-join-c0", 3);
    let (p1_all, d1_all) = setup("xs-join-c1", 4);
    let s1_addrs: Vec<&str> = p1_all.split(',').collect();
    let s1_founders = s1_addrs[..3].join(",");
    let s1_vec: Vec<String> = s1_addrs.iter().map(|s| (*s).to_string()).collect();

    let mut s0: Vec<Daemon> = (0..3)
        .map(|i| Daemon::spawn(i, &p0, &d0[i], &["--accounts", "s0=1000", "--calm"]))
        .collect();
    let mut s1: Vec<Daemon> = (0..3)
        .map(|i| Daemon::spawn(i, &s1_founders, &d1_all[i], &["--accounts", "s1=1000", "--calm", "--mono-keys", "s1"]))
        .collect();

    // Emit cross-shard debit and let s0 compact first, then drop incoming ACKs on s0 while s1 compacts.
    s0[0].cmd(json!({
        "cmd": "write",
        "payload": {
            "op": "withdraw_if",
            "acct": "s0",
            "amt": 150,
            "xshard": {"to": s1_vec, "acct": "s1"}
        }
    }));
    let s1_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let sts: Vec<Value> = s1.iter_mut().map(Daemon::state).collect();
        if sts.iter().all(|x| x["state"]["s1"] == json!(1150) && x["state"] == sts[0]["state"] && x["tips"] == sts[0]["tips"] && x["unstable"] == 0) {
            break;
        }
        assert!(Instant::now() < s1_deadline, "s1 did not converge on 1150: {sts:#?}");
        sleep(Duration::from_millis(5));
    }
    let dl = Instant::now() + Duration::from_secs(5);
    loop {
        if s1.iter_mut().all(|d| d.state()["unstable"] == 0) {
            break;
        }
        assert!(Instant::now() < dl, "s1 did not compact credit event");
        sleep(Duration::from_millis(10));
    }

    // Drop ACKs back to s0 so s0 keeps retrying XShardCredit while node 3 joins s1 post-compaction.
    for d in &mut s0 {
        d.loss(1.0);
    }
    s1.push(common::Daemon::spawn_args(
        &["--listen", s1_addrs[3], "--join", s1_addrs[0], "--accounts", "s1=1000", "--calm", "--mono-keys", "s1"],
        &d1_all[3],
    ));
    let join_dl = Instant::now() + Duration::from_secs(8);
    loop {
        let sts: Vec<Value> = s1.iter_mut().map(Daemon::state).collect();
        if sts.iter().all(|x| x["epoch"] == 1 && x["state"]["s1"] == 1150) && sts[3]["id"] == 3 {
            break;
        }
        assert!(Instant::now() < join_dl, "s1 joiner did not admit cleanly");
        sleep(Duration::from_millis(10));
    }

    // Wait across multiple s0 retry intervals hitting s1[0..4] (including joiner s1[3]), then un-loss s0.
    sleep(Duration::from_millis(500));
    for d in &mut s0 {
        d.loss(0.0);
    }
    let clear_dl = Instant::now() + Duration::from_secs(5);
    loop {
        if s0.iter_mut().all(|d| d.state()["outbox"] == 0) {
            break;
        }
        assert!(Instant::now() < clear_dl, "s0 did not clear outbox after heal");
        sleep(Duration::from_millis(10));
    }
    for d in &mut s1 {
        assert_eq!(d.state()["state"]["s1"], json!(1150), "post-compaction joiner must not double-credit");
    }
    eprintln!("[EXP-XSHARD-JOIN] post-compaction joiner retained seen_tx under retries: s1=1150 across 4 nodes");
    for d in &mut s0 {
        d.shutdown();
    }
    for d in &mut s1 {
        d.shutdown();
    }
}

fn run_global_wan(n: usize, ops_per_node: usize) -> (f64, i64) {
    let num_shards = n / 3;
    let accts: String = (0..num_shards).map(|s| format!("s{s}=10000")).collect::<Vec<_>>().join(",");
    let (peers, dirs) = setup(&format!("glob-wan-{n}"), n);
    let mut ds: Vec<Daemon> = (0..n)
        .map(|i| Daemon::spawn(i, &peers, &dirs[i], &["--accounts", &accts, "--hb", "50"]))
        .collect();
    for d in &mut ds {
        d.loss(0.05);
        d.delay(20.0, 15.0);
    }

    let t0 = Instant::now();
    let mut total_ops = 0usize;
    for k in 0..(n * ops_per_node) {
        let g = k % n;
        let s_src = g / 3;
        if k % 10 == 0 && num_shards > 1 {
            let s_dst = (s_src + 1) % num_shards;
            ds[g].write("withdraw_if", &format!("s{s_src}"), 20);
            ds[g].write("deposit", &format!("s{s_dst}"), 20);
            total_ops += 2;
        } else {
            let op = if k % 3 == 0 { "deposit" } else { "withdraw_if" };
            ds[g].write(op, &format!("s{s_src}"), 10);
            total_ops += 1;
        }
    }

    // Identical termination predicate to sharded: every daemon delivered, unstable == 0, identical state & tips.
    let deadline = Instant::now() + Duration::from_secs(10 * n as u64); // guard only: Windows runners are ~10x slower
    loop {
        let st: Vec<Value> = ds.iter_mut().map(Daemon::state).collect();
        let all_ok = st.iter().all(|x| {
            x["delivered"].as_u64().unwrap() as usize >= total_ops
                && x["unstable"] == 0
                && x["outbox"] == 0
                && x["state"] == st[0]["state"]
                && x["tips"] == st[0]["tips"]
        });
        if all_ok {
            break;
        }
        assert!(Instant::now() < deadline, "global wan {n} did not reach quiescence");
        sleep(Duration::from_millis(5));
    }
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let sum = sum_balances(&ds[0].state()["state"]);
    for d in &mut ds {
        d.shutdown();
    }
    (elapsed_ms, sum)
}

fn run_sharded_wan_native(n: usize, ops_per_node: usize) -> (f64, i64, usize) {
    let num_shards = n / 3;
    let mut peer_lists: Vec<Vec<String>> = Vec::new();
    let mut shard_dirs = Vec::new();
    let mut shards: Vec<Vec<Daemon>> = Vec::new();
    for s in 0..num_shards {
        let (peers, dirs) = setup(&format!("sh-wan-{n}-{s}"), 3);
        let accts = format!("s{s}=10000");
        let ds: Vec<Daemon> = (0..3)
            .map(|i| Daemon::spawn(i, &peers, &dirs[i], &["--accounts", &accts, "--hb", "50", "--calm"]))
            .collect();
        peer_lists.push(peers.split(',').map(str::to_string).collect());
        shard_dirs.push(dirs);
        shards.push(ds);
    }
    for ds in &mut shards {
        for d in ds {
            d.loss(0.05);
            d.delay(20.0, 15.0);
        }
    }

    let t0 = Instant::now();
    let mut expected_events_per_shard = vec![0usize; num_shards];
    let mut xshard_count = 0usize;
    for k in 0..(n * ops_per_node) {
        let g = k % n;
        let s_src = g / 3;
        let l_src = g % 3;
        if k % 10 == 0 && num_shards > 1 {
            let s_dst = (s_src + 1) % num_shards;
            let r = shards[s_src][l_src].cmd(json!({
                "cmd": "write",
                "payload": {
                    "op": "withdraw_if",
                    "acct": format!("s{s_src}"),
                    "amt": 20,
                    "xshard": {"to": peer_lists[s_dst], "acct": format!("s{s_dst}")}
                }
            }));
            assert!(r.get("id").is_some(), "xshard write failed: {r}");
            expected_events_per_shard[s_src] += 1;
            expected_events_per_shard[s_dst] += 1;
            xshard_count += 1;
        } else {
            let op = if k % 3 == 0 { "deposit" } else { "withdraw_if" };
            shards[s_src][l_src].write(op, &format!("s{s_src}"), 10);
            expected_events_per_shard[s_src] += 1;
        }
    }

    // Converge purely via daemon-native cross-shard UDP receipts (no harness relay!)
    let deadline = Instant::now() + Duration::from_secs(10 * n as u64); // guard only: Windows runners are ~10x slower
    loop {
        let mut all_ok = true;
        for (s, ds) in shards.iter_mut().enumerate() {
            let st: Vec<Value> = ds.iter_mut().map(Daemon::state).collect();
            let shard_ok = st.iter().all(|x| {
                x["delivered"].as_u64().unwrap() as usize >= expected_events_per_shard[s]
                    && x["unstable"] == 0
                    && x["outbox"] == 0
                    && x["state"] == st[0]["state"]
                    && x["tips"] == st[0]["tips"]
            });
            if !shard_ok {
                all_ok = false;
                break;
            }
        }
        if all_ok {
            break;
        }
        assert!(Instant::now() < deadline, "sharded wan {n} did not converge");
        sleep(Duration::from_millis(5));
    }
    let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let mut total_sum = 0i64;
    for ds in &mut shards {
        total_sum += sum_balances(&ds[0].state()["state"]);
        for d in ds {
            d.shutdown();
        }
    }
    drop(shard_dirs);
    (elapsed_ms, total_sum, xshard_count)
}

/// CI-sized: conservation and native cross-shard convergence under WAN delay and loss.
#[test]
fn sharded_daemons_vs_global_under_wan_delay_and_loss() {
    wan_sweep(&[6, 12], 1);
}

/// The full EXP-WAN-SHARD sweep behind the README numbers (minutes; ~9 on a Windows runner):
///   cargo test --release --test calm_sharding_proof wan_sweep_benchmark -- --ignored --nocapture
#[test]
#[ignore]
fn wan_sweep_benchmark() {
    wan_sweep(&[6, 12, 18, 24, 30], 3);
}

fn wan_sweep(sizes: &[usize], trials: usize) {
    let ops_per_node = 30;
    for &n in sizes {
        let mut g_times = Vec::with_capacity(trials);
        let mut s_times = Vec::with_capacity(trials);
        let mut x_cnt_last = 0usize;
        let expected_deposits: i64 = (0..n * ops_per_node)
            .filter(|k| k % 10 != 0 && k % 3 == 0)
            .count() as i64
            * 10;
        let expected_withdraws: i64 = (0..n * ops_per_node)
            .filter(|k| k % 10 != 0 && k % 3 != 0)
            .count() as i64
            * 10;
        let expected_total = (n / 3) as i64 * 10_000 + expected_deposits - expected_withdraws;
        for _ in 0..trials {
            let (g_ms, g_sum) = run_global_wan(n, ops_per_node);
            let (s_ms, s_sum, x_cnt) = run_sharded_wan_native(n, ops_per_node);
            assert_eq!(g_sum, expected_total, "global wan conservation failed");
            assert_eq!(s_sum, expected_total, "sharded wan conservation failed");
            g_times.push(g_ms);
            s_times.push(s_ms);
            x_cnt_last = x_cnt;
        }
        g_times.sort_by(|a, b| a.partial_cmp(b).unwrap());
        s_times.sort_by(|a, b| a.partial_cmp(b).unwrap());
        eprintln!(
            "[EXP-WAN-SHARD n={n:2} ops={ops_per_node} trials={trials}] global_quiescent med={:.1} ms ({:.1}..{:.1}) | \
             sharded_quiescent med={:.1} ms ({:.1}..{:.1}) | native_xshard={x_cnt_last} sum={expected_total}",
            g_times[trials / 2], g_times[0], g_times[trials - 1],
            s_times[trials / 2], s_times[0], s_times[trials - 1],
        );
    }
}

#[test]
fn calm_with_evict_unblocks_gc_on_dead_peer_and_preserves_mono_rejoin() {
    let (peers, dirs) = setup("calm-evict", 3);
    let flags = [
        "--accounts", "m0=1000,x0=1000",
        "--calm", "--mono-keys", "m0",
        "--evict", "300", "--retire", "1800",
    ];
    let mut ds: Vec<Daemon> = (0..3).map(|i| Daemon::spawn(i, &peers, &dirs[i], &flags)).collect();

    // Partition node 2 and submit an immediate monotonic m0 deposit on node 2 while cut off.
    ds[0].block(&[2]);
    ds[1].block(&[2]);
    ds[2].block(&[0, 1]);
    let mono_id = ds[2].write("deposit", "m0", 40);
    assert_eq!(ds[2].status(&mono_id), json!({"stage": "final", "applied": true}));

    // Quorum (0, 1) accepts a non-monotonic write, evicts 2, and compacts store without waiting for 2.
    let x_id = ds[0].write("deposit", "x0", 10);
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let s0 = ds[0].state();
        if s0["out"] == json!([2]) && s0["checkpoint"]["x0"] == json!(1010) && s0["unstable"] == json!(0) {
            break;
        }
        assert!(Instant::now() < deadline, "quorum did not evict & compact x0: {s0}");
        sleep(Duration::from_millis(20));
    }
    assert_eq!(ds[0].status(&x_id), json!({"stage": "final", "applied": true}));

    // Heal partition: node 2 receives snapshot, rejoins, re-emits its mono deposit, and all agree.
    ds[0].block(&[]);
    ds[1].block(&[]);
    ds[2].block(&[]);
    let deadline = Instant::now() + Duration::from_secs(6);
    loop {
        let states: Vec<Value> = ds.iter_mut().map(Daemon::state).collect();
        if states.iter().all(|s| s["out"] == json!([]) && s["state"]["m0"] == json!(1040) && s["state"]["x0"] == json!(1010)) {
            break;
        }
        assert!(Instant::now() < deadline, "cluster did not converge after mono rejoin: {states:?}");
        sleep(Duration::from_millis(25));
    }
    assert_eq!(ds[2].status(&mono_id), json!({"stage": "final", "applied": true}));

    // Now permanently kill node 2; surviving quorum must evict + retire 2 and drain store.
    ds[2].child.kill().unwrap();
    ds[2].child.wait().unwrap();
    let _x2 = ds[0].write("deposit", "x0", 5);
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        let s0 = ds[0].state();
        let retired = s0["peers"].as_array().is_some_and(|p| p.get(2).and_then(Value::as_str) == Some(""));
        if retired && s0["checkpoint"]["x0"] == json!(1015) && s0["unstable"] == json!(0) {
            break;
        }
        assert!(Instant::now() < deadline, "quorum did not retire dead peer 2 and drain store: {s0}");
        sleep(Duration::from_millis(25));
    }
    for d in &mut ds[..2] {
        d.shutdown();
    }
}

#[test]
fn calm_evict_partition_quick_kill_and_long_kill() {
    let (peers, dirs) = setup("calm-evict-kill-seq", 3);
    let flags = [
        "--accounts", "m0=1000,x0=1000",
        "--calm", "--mono-keys", "m0",
        "--evict", "300", "--retire", "10000",
    ];
    let mut ds: Vec<Daemon> = (0..3).map(|i| Daemon::spawn(i, &peers, &dirs[i], &flags)).collect();

    // 1. Partition node 2 and write multiple monotonic deposits on node 2 while cut off.
    ds[0].block(&[2]);
    ds[1].block(&[2]);
    ds[2].block(&[0, 1]);
    let mut mono_ids = Vec::new();
    for _ in 0..5 {
        mono_ids.push(ds[2].write("deposit", "m0", 12));
    }
    let _x = ds[0].write("deposit", "x0", 10);
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let s0 = ds[0].state();
        if s0["out"] == json!([2]) && s0["checkpoint"]["x0"] == json!(1010) {
            break;
        }
        assert!(Instant::now() < deadline, "did not evict 2: {s0}");
        sleep(Duration::from_millis(20));
    }

    // Heal partition and converge (m0 must be 1060).
    ds[0].block(&[]);
    ds[1].block(&[]);
    ds[2].block(&[]);
    let deadline = Instant::now() + Duration::from_secs(6);
    loop {
        let sts: Vec<Value> = ds.iter_mut().map(Daemon::state).collect();
        if sts.iter().all(|s| s["out"] == json!([]) && s["checkpoint"]["m0"] == json!(1060) && s["checkpoint"]["x0"] == json!(1010)) {
            break;
        }
        assert!(Instant::now() < deadline, "did not converge after partition: {sts:?}");
        sleep(Duration::from_millis(20));
    }

    // 2. Quick SIGKILL on node 2 (back before eviction): must NOT re-emit reemit_mono.
    ds[2].child.kill().unwrap();
    ds[2].child.wait().unwrap();
    ds[2] = Daemon::spawn(2, &peers, &dirs[2], &flags);
    let _d = ds[0].write("deposit", "m0", 7);
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let sts: Vec<Value> = ds.iter_mut().map(Daemon::state).collect();
        if sts.iter().all(|s| s["out"] == json!([]) && s["checkpoint"]["m0"] == json!(1067) && s["tips"] == sts[0]["tips"]) {
            break;
        }
        assert!(Instant::now() < deadline, "diverged or double-applied after quick kill: {sts:?}");
        sleep(Duration::from_millis(20));
    }

    // 3. Long SIGKILL on node 2 (past --evict so peers evict 2 again, then node 2 restarts and rejoins).
    ds[2].child.kill().unwrap();
    ds[2].child.wait().unwrap();
    let _d2 = ds[0].write("deposit", "m0", 3);
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let s0 = ds[0].state();
        if s0["out"] == json!([2]) && s0["checkpoint"]["m0"] == json!(1070) {
            break;
        }
        assert!(Instant::now() < deadline, "quorum did not evict dead 2: {s0}");
        sleep(Duration::from_millis(20));
    }
    ds[2] = Daemon::spawn(2, &peers, &dirs[2], &flags);
    let deadline = Instant::now() + Duration::from_secs(6);
    loop {
        let sts: Vec<Value> = ds.iter_mut().map(Daemon::state).collect();
        if sts.iter().all(|s| {
            s["out"] == json!([])
                && s["checkpoint"]["m0"] == json!(1070)
                && s["delivered"] == sts[0]["delivered"]
                && s["tips"] == sts[0]["tips"]
        }) {
            break;
        }
        assert!(Instant::now() < deadline, "node 2 diverged after long kill rejoin: {sts:?}");
        sleep(Duration::from_millis(25));
    }
    for id in &mono_ids {
        assert_eq!(ds[2].status(id), json!({"stage": "final", "applied": true}));
    }
    for d in &mut ds {
        d.shutdown();
    }
}
