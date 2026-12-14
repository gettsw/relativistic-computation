//! Port of rfsa_sim/contract.py: replay every scenario in contract_golden.json through the Rust
//! replica and require the exact JSON value under "expect" (events, delivery order, balances,
//! checkpoints, stats and the full send log).
use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;

use rfsa_daemon::apps::bank::BankLedger;
use rfsa_daemon::core::event::CausalEvent;
use rfsa_daemon::core::node::{Action, Cluster, Ctx, Msg, Net, Stats};
use rfsa_daemon::scheduler::Sim;
use serde_json::{json, Value};

type Log = Rc<RefCell<Vec<Value>>>;

/// ScriptNet: fixed delay matrix, an optional timed cut, and drop rules on the nth message per link.
struct ScriptNet {
    sc: Value,
    count: HashMap<(&'static str, usize, usize), u64>, // keyed by node index (= address)
    log: Log,
}

impl Net for ScriptNet {
    fn send(&mut self, sim: &mut Sim<Action>, msg: Msg, id: Option<usize>, from: &str, to: &str, size: usize) {
        let (src, dst): (usize, usize) = (from.parse().unwrap(), to.parse().unwrap());
        let kind = msg.kind();
        let c = self.count.entry((kind, src, dst)).or_default();
        let nth = *c;
        *c += 1;
        let cut = match &self.sc["cut"] {
            Value::Array(c) => {
                let side = |x: usize| c[2].as_array().unwrap().iter().any(|v| v.as_u64() == Some(x as u64));
                c[0].as_f64().unwrap() <= sim.t && sim.t < c[1].as_f64().unwrap() && side(src) != side(dst)
            }
            _ => false,
        };
        let dropped = self.sc["drops"].as_array().unwrap().iter().any(|d| *d == json!([kind, src, dst, nth]));
        let body = match &msg {
            Msg::Event(e) | Msg::FetchReply(e) => json!(e.id),
            Msg::SyncReply(evs) => json!(evs.iter().map(|e| &e.id).collect::<Vec<_>>()),
            Msg::Frontier(t) => json!(t),
            Msg::Sync(t) => json!(t),
            Msg::Fetch(pid) | Msg::Hello(pid) => json!(pid),
            // the bank ledger's snapshot is its balances as JSON
            Msg::Snapshot(s) => json!([s.epoch, serde_json::from_slice::<Value>(&s.base).unwrap()]),
            Msg::XShardCredit { tx_id, .. } | Msg::XShardAck(tx_id) => json!(tx_id),
        };
        let fate = if cut {
            "cut"
        } else if dropped {
            "dropped"
        } else {
            sim.at(self.sc["delay"][src][dst].as_f64().unwrap(), Action::Deliver { src: id, dst, msg });
            "ok"
        };
        self.log.borrow_mut().push(json!([sim.t, kind, src, dst, size, body, fate]));
    }
}

fn sorted<'a>(ids: impl Iterator<Item = &'a String>) -> Vec<&'a String> {
    let mut v: Vec<_> = ids.collect();
    v.sort();
    v
}

fn run(sc: &Value) -> Value {
    let n = sc["n"].as_u64().unwrap() as usize;
    let total = n + sc["spares"].as_u64().unwrap_or(0) as usize;
    let f = |k: &str| sc[k].as_f64().unwrap();
    let log: Log = Rc::default();
    let events: Rc<RefCell<BTreeMap<String, CausalEvent>>> = Rc::default();
    let order: Rc<RefCell<Vec<Vec<String>>>> = Rc::new(RefCell::new(vec![vec![]; total]));
    let (ev2, ord2) = (events.clone(), order.clone());
    let cx = Ctx {
        sim: Sim::default(),
        net: Box::new(ScriptNet { sc: sc.clone(), count: HashMap::new(), log: log.clone() }),
        stats: Stats::default(),
        hook: Box::new(move |i: usize, ev: &CausalEvent| {
            ev2.borrow_mut().insert(ev.id.clone(), ev.clone());
            ord2.borrow_mut()[i].push(ev.id.clone());
        }),
        notice: Box::new(|_| {}),
        n,
        fetch_after: f("fetch_after"),
        rtx: f("rtx"),
        hb: f("hb"),
        t_evict: sc["t_evict"].as_f64(),
        t_retire: sc["t_retire"].as_f64(),
    };
    let bank: BankLedger = serde_json::from_value(sc["accounts"].clone()).unwrap();
    let mut cl = Cluster::new(cx, &bank, total - n);
    let join_at = sc["join_at"].as_array().map(|a| a.iter().map(|t| t.as_f64().unwrap()).collect::<Vec<_>>());
    let starts: Vec<f64> = (0..n).map(|i| i as f64).chain(join_at.unwrap_or_else(|| (n..total).map(|i| i as f64).collect())).collect();
    cl.start(&starts.iter().map(|&t| (t, 25.0 + t)).collect::<Vec<_>>());
    for w in sc["writes"].as_array().unwrap() {
        let i = w[1].as_u64().unwrap() as usize;
        cl.cx.sim.at(w[0].as_f64().unwrap(), Action::Emit(i, w[2].clone()));
    }
    cl.run(f("until"));

    let mut evs: Vec<CausalEvent> = events.borrow().values().cloned().collect();
    evs.sort_by(|a, b| (a.height, a.author, &a.id).cmp(&(b.height, b.author, &b.id)));
    let order = order.borrow();
    let nodes: Vec<Value> = cl
        .nodes
        .iter()
        .enumerate()
        .map(|(k, nd)| {
            json!({
                "delivered": order[k],
                "balances": nd.state(),
                "checkpoint": nd.ledger.base,
                "live": sorted(nd.ledger.live.keys()),
                "store": sorted(nd.store.keys()),
                "pending": sorted(nd.pending.keys()),
                "tips": sorted(nd.tips.iter().map(|t| &t.0)),
                "known": nd.known.iter().map(|k| sorted(k.iter())).collect::<Vec<_>>(),
                "epoch": nd.epoch,
                "out": nd.out,
                "peers": nd.peers,
            })
        })
        .collect();
    let s = &cl.cx.stats;
    let mut stats = json!({"parents": s.parents, "attempts": s.attempts, "fold_lag_h": s.fold_lag_h});
    for (k, v) in &s.counters {
        stats[k] = json!(v);
    }
    let log = log.borrow().clone();
    json!({
        "events": evs.iter().map(|e| json!({"id": e.id, "author": e.author, "seq": e.seq, "height": e.height,
            "parents": e.parents, "payload": e.payload})).collect::<Vec<_>>(),
        "nodes": nodes,
        "stats": stats,
        "log": log,
    })
}

#[test]
fn golden_contract() {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../rfsa_sim/contract_golden.json");
    let golden: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let golden = golden.as_object().unwrap();
    for name in ["conflict", "lost-parent", "partition-heal", "evict-rejoin", "rejoin-ahead", "settle", "stall-revote", "retire", "two-rejoin", "rejoin-own-vote", "split-two", "join"] {
        assert!(golden.contains_key(name), "golden file lacks scenario {name}");
    }
    for (name, g) in golden {
        let got = run(&g["input"]);
        let want = &g["expect"];
        for key in ["events", "nodes", "stats", "log"] {
            // per-section so a failure points at the first diverging part
            assert_eq!(got[key], want[key], "scenario {name}: {key} differs");
        }
        assert_eq!(&got, want, "scenario {name}");
    }
}
