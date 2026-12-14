//! Shared by the integration tests and the benchmark: real daemon processes driven over stdin.
#![allow(dead_code)] // each test file uses a different subset

use std::io::{BufRead, BufReader, Write};
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

use serde_json::{json, Value};

/// The cluster key every test node gets unless its args name another --key-file.
pub const KEY: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/common/cluster.key");

pub struct Daemon {
    pub child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
}

impl Daemon {
    pub fn spawn(id: usize, peers: &str, data: &Path, extra: &[&str]) -> Self {
        Self::spawn_args(&[&["--id", &id.to_string(), "--peers", peers], extra].concat(), data)
    }

    /// A node with `args` (e.g. --listen ADDR --join ADDR) and the shared key, accounts and timings.
    pub fn spawn_args(args: &[&str], data: &Path) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_rfsa-daemon"))
            .args(["--data", data.to_str().unwrap()])
            .args(["--accounts", "a=100,b=100", "--hb", "50", "--rtx", "200", "--fetch-after", "10"])
            .args(["--key-file", KEY])
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .expect("spawn rfsa-daemon");
        let stdin = child.stdin.take().unwrap();
        let stdout = BufReader::new(child.stdout.take().unwrap());
        Daemon { child, stdin, stdout }
    }

    pub fn cmd(&mut self, c: Value) -> Value {
        writeln!(self.stdin, "{c}").unwrap();
        let mut line = String::new();
        self.stdout.read_line(&mut line).unwrap();
        serde_json::from_str(&line).unwrap_or_else(|_| panic!("bad reply to {c}: {line:?}"))
    }

    /// The new event's id.
    pub fn write(&mut self, op: &str, acct: &str, amt: i64) -> String {
        let r = self.cmd(json!({"cmd": "write", "payload": {"op": op, "acct": acct, "amt": amt}}));
        r["id"].as_str().unwrap_or_else(|| panic!("{r}")).to_string()
    }

    /// {"stage", "applied"}: what became of write `id` here.
    pub fn status(&mut self, id: &str) -> Value {
        self.cmd(json!({"cmd": "status", "id": id}))
    }

    pub fn state(&mut self) -> Value {
        self.cmd(json!({"cmd": "state"}))
    }

    pub fn block(&mut self, peers: &[usize]) {
        self.cmd(json!({"cmd": "block", "peers": peers}));
    }

    pub fn loss(&mut self, rate: f64) -> Value {
        self.cmd(json!({"cmd": "loss", "rate": rate}))
    }

    pub fn delay(&mut self, base_ms: f64, jitter_ms: f64) -> Value {
        self.cmd(json!({"cmd": "delay", "base_ms": base_ms, "jitter_ms": jitter_ms}))
    }

    pub fn shutdown(&mut self) {
        writeln!(self.stdin, "{}", json!({"cmd": "shutdown"})).unwrap();
        assert!(self.child.wait().unwrap().success());
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.child.kill(); // only matters when a test fails mid-way
    }
}

/// Polls (every ms) until every daemon has delivered `writes` events with identical tips and
/// state; returns how long that took.
pub fn converge(ds: &mut [Daemon], writes: usize, within: Duration) -> Duration {
    let t0 = Instant::now();
    loop {
        let s: Vec<Value> = ds.iter_mut().map(Daemon::state).collect();
        if s.iter().all(|x| x["delivered"] == writes && x["state"] == s[0]["state"] && x["tips"] == s[0]["tips"]) {
            return t0.elapsed();
        }
        assert!(t0.elapsed() < within, "no convergence within {within:?}: {s:#?}");
        sleep(Duration::from_millis(1));
    }
}

/// Per-node data dirs, deleted on drop (also when a test panics). Bind it before the daemons so
/// they are killed first.
pub struct Dirs(Vec<PathBuf>);

impl Deref for Dirs {
    type Target = [PathBuf];
    fn deref(&self) -> &[PathBuf] {
        &self.0
    }
}

impl Drop for Dirs {
    fn drop(&mut self) {
        for d in &self.0 {
            let _ = std::fs::remove_dir_all(d);
        }
    }
}

/// `n` free loopback UDP addresses as a --peers list, and an empty data dir per node.
pub fn setup(name: &str, n: usize) -> (String, Dirs) {
    // free for TCP and UDP alike: with --evict or --join a daemon binds both (Windows reserves some
    // TCP ranges, so a port free for UDP alone can fail with os error 10013)
    // Ports are released before the daemons bind them, so a parallel setup() could be handed the
    // same just-freed port (os error 98 in CI); never give out a port twice in this process.
    static GIVEN: std::sync::Mutex<Vec<u16>> = std::sync::Mutex::new(Vec::new());
    let both = || loop {
        let tcp = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = tcp.local_addr().unwrap().port();
        let mut given = GIVEN.lock().unwrap();
        if given.contains(&port) {
            continue;
        }
        if let Ok(udp) = std::net::UdpSocket::bind(tcp.local_addr().unwrap()) {
            given.push(port);
            return (tcp, udp);
        }
    };
    let socks: Vec<_> = (0..n).map(|_| both()).collect();
    let peers = socks.iter().map(|s| s.1.local_addr().unwrap().to_string()).collect::<Vec<_>>().join(",");
    drop(socks); // free the ports for the daemons
    let dirs: Vec<PathBuf> = (0..n)
        .map(|i| std::env::temp_dir().join(format!("rfsa-{name}-{}-{i}", std::process::id())))
        .collect();
    for d in &dirs {
        let _ = std::fs::remove_dir_all(d);
    }
    (peers, Dirs(dirs))
}
