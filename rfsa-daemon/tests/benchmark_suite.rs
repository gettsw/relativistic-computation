//! Benchmarks against real daemon processes. Ignored by plain `cargo test`; run with
//!
//!   cargo test --release --test benchmark_suite -- --ignored --nocapture --test-threads 1
//!
//! (--test-threads 1 so the two benchmarks don't compete for the CPU.)
//! Tunables (env): RFSA_BENCH_CONCURRENCY (default "1,10,50" client connections),
//! RFSA_BENCH_SECS (default 3, per concurrency level), RFSA_BENCH_HEAL_ROUNDS (default 10).
mod common;

use std::io;
use std::thread::sleep;
use std::time::{Duration, Instant};

use common::{converge, setup, Daemon};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

fn env<T: std::str::FromStr>(k: &str, default: T) -> T {
    std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

/// Nearest-rank percentile of sorted samples.
fn pct(sorted: &[Duration], p: f64) -> Duration {
    sorted[((p / 100.0 * sorted.len() as f64).ceil() as usize).clamp(1, sorted.len()) - 1]
}

fn ms(d: Duration) -> String {
    format!("{:.3} ms", d.as_secs_f64() * 1e3)
}

#[cfg(unix)]
async fn connect(path: &str) -> io::Result<tokio::net::UnixStream> {
    tokio::net::UnixStream::connect(path).await
}

#[cfg(windows)]
async fn connect(path: &str) -> io::Result<tokio::net::windows::named_pipe::NamedPipeClient> {
    tokio::net::windows::named_pipe::ClientOptions::new().open(path)
}

/// Connects, retrying while the daemon starts up (or, for a pipe, while every instance is busy).
async fn connect_retry(path: &str) -> impl tokio::io::AsyncRead + tokio::io::AsyncWrite {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match connect(path).await {
            Ok(s) => return s,
            Err(e) if Instant::now() > deadline => panic!("connect {path}: {e}"),
            Err(_) => tokio::time::sleep(Duration::from_millis(1)).await,
        }
    }
}

/// One client connection writing back-to-back until `until`; returns each write's send-to-ack time.
async fn writer(path: String, until: Instant) -> Vec<Duration> {
    let (r, mut w) = tokio::io::split(connect_retry(&path).await);
    let mut replies = BufReader::new(r).lines();
    let req = br#"{"cmd":"write","payload":{"op":"deposit","acct":"a","amt":1}}"#;
    let mut lat = Vec::new();
    while Instant::now() < until {
        let t = Instant::now();
        w.write_all(req).await.unwrap();
        w.write_all(b"\n").await.unwrap();
        let reply = replies.next_line().await.unwrap().expect("daemon closed the socket");
        lat.push(t.elapsed());
        assert!(reply.starts_with(r#"{"id":"#), "write rejected: {reply}");
    }
    lat
}

/// Single-node write throughput and ack latency over the local socket, per concurrency level.
#[test]
#[ignore]
fn write_throughput_and_latency() {
    let secs: f64 = env("RFSA_BENCH_SECS", 3.0);
    let levels: Vec<usize> = env("RFSA_BENCH_CONCURRENCY", "1,10,50".to_string())
        .split(',')
        .map(|c| c.trim().parse().expect("RFSA_BENCH_CONCURRENCY: comma-separated counts"))
        .collect();
    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
    println!("\nwrite load: 1 node, {secs} s per level, deposit over the local socket");
    println!("{:>7} {:>9} {:>11} {:>11} {:>11} {:>11} {:>11}", "clients", "writes", "ops/s", "p50", "p95", "p99", "max");
    for c in levels {
        let (peers, dirs) = setup(&format!("bench-{c}"), 1);
        let socket = if cfg!(windows) {
            format!(r"\\.\pipe\rfsa-bench-{}-{c}", std::process::id())
        } else {
            dirs[0].join("rfsa.sock").to_string_lossy().into_owned()
        };
        let mut d = Daemon::spawn(0, &peers, &dirs[0], &["--socket", &socket]);
        d.state(); // daemon is up, so the socket is bound

        let (lat, wall) = rt.block_on(async {
            let t0 = Instant::now();
            let until = t0 + Duration::from_secs_f64(secs);
            let tasks: Vec<_> = (0..c).map(|_| tokio::spawn(writer(socket.clone(), until))).collect();
            let mut lat = Vec::new();
            for t in tasks {
                lat.extend(t.await.unwrap());
            }
            (lat, t0.elapsed())
        });
        // every acked write really landed
        assert_eq!(d.state()["delivered"], lat.len(), "acked writes missing from the ledger");
        d.shutdown();

        let mut sorted = lat;
        sorted.sort();
        println!(
            "{c:>7} {:>9} {:>11.0} {:>11} {:>11} {:>11} {:>11}",
            sorted.len(),
            sorted.len() as f64 / wall.as_secs_f64(),
            ms(pct(&sorted, 50.0)),
            ms(pct(&sorted, 95.0)),
            ms(pct(&sorted, 99.0)),
            ms(*sorted.last().unwrap()),
        );
    }
}

/// Partition {0,1} | {2}, write on both sides, heal, and time until all three nodes report the
/// same frontier (tips), delivered count and balances. The stopwatch starts before the first
/// unblock command, so it includes the three control round trips.
#[test]
#[ignore]
fn partition_heal_time() {
    let rounds: usize = env("RFSA_BENCH_HEAL_ROUNDS", 10);
    let (peers, dirs) = setup("bench-heal", 3);
    let mut ds: Vec<Daemon> = (0..3).map(|i| Daemon::spawn(i, &peers, &dirs[i], &[])).collect();
    let mut writes = 0;
    let mut took = Vec::new();
    println!("\npartition heal: 3 nodes, hb 50 ms, fetch-after 10 ms, {rounds} rounds");
    for round in 1..=rounds {
        ds[0].block(&[2]);
        ds[1].block(&[2]);
        ds[2].block(&[0, 1]);
        ds[0].write("deposit", "a", 1);
        ds[1].write("withdraw_if", "a", 1);
        ds[2].write("deposit", "b", 1);
        writes += 3;
        sleep(Duration::from_millis(200)); // let each side settle on its own view
        let (s0, s2) = (ds[0].state(), ds[2].state());
        assert_eq!(s0["delivered"], writes - 1, "majority side: {s0}");
        assert_eq!(s2["delivered"], writes - 2, "minority side: {s2}");

        let t0 = Instant::now();
        for d in &mut ds {
            d.block(&[]);
        }
        converge(&mut ds, writes, Duration::from_secs(5));
        let t = t0.elapsed();
        println!("  round {round:>2}: healed in {}", ms(t));
        took.push(t);
    }
    for d in &mut ds {
        d.shutdown();
    }
    took.sort();
    println!(
        "heal time: min {}  median {}  max {}  (convergence polled every 1 ms)",
        ms(took[0]),
        ms(pct(&took, 50.0)),
        ms(*took.last().unwrap())
    );
}
