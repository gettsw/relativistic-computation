"""Live RFSA vs Raft window, driven by the reference code itself.

    python -m rfsa_sim.dashboard [--nodes 5] [--seed 1] [--rate 20]

Both systems get the same client ops on statistically identical networks (core.transport), as in
benchmarks/jitter_test.py. RFSA is core.node.Cluster, Raft is jitter_test.Raft; nothing is
re-implemented here. Times are simulated milliseconds.

  RFSA tentative  answered at the origin node at once; may still change
  RFSA durable    delivered to a majority
  RFSA final      folded into the checkpoint (every node holds it)
  Raft commit     on a majority; durable and final at once
"""
from __future__ import annotations

import argparse
import json
import random
from collections import Counter, deque

from .benchmarks.jitter_test import ACCOUNTS, CALM, Raft
from .core.ledger import BankLedger, apply_entry
from .core.node import Cluster
from .core.transport import Sim, Transport

WARM = 1500.0  # ms before client load starts, so Raft has a leader
OPS = ["deposit", "withdraw", "withdraw_if", "withdraw_if"]  # same mix as jitter_test.workload


def p99(xs):
    if not xs:
        return None
    s = sorted(xs)
    return s[min(len(s) - 1, int(0.99 * len(s)))]


class Engine:
    """Both clusters on one event loop. No GUI in here, so tests can drive it."""

    def __init__(self, n=5, seed=1, rate=20.0):
        self.n, self.rate, self.rng = n, rate, random.Random(seed)
        self.sim = Sim()
        self.nets = [Transport(self.sim, random.Random(seed + 2), **CALM),   # RFSA
                     Transport(self.sim, random.Random(seed + 1), **CALM)]   # Raft
        self.cut_group = set()
        self.ops = {}  # op id -> dict(t, node, payload, tent, final, dur, fin, raft_ok)
        self.done = {"dur": deque(), "fin": deque()}  # (t done, latency)
        self.reversals = self.cond_final = 0
        self.samples = deque(maxlen=120)

        copies, q = Counter(), n // 2 + 1

        def hook(i, ev):
            oid = ev.payload["id"]
            copies[oid] += 1
            if copies[oid] == q:
                del copies[oid]
                self._mark(oid, "dur")

        self.cl = Cluster(n, self.sim, self.nets[0], BankLedger(ACCOUNTS), 0.0, 200.0, hook)
        self.cl.start(50.0, [(self.rng.uniform(0, 50), self.rng.uniform(0, 50)) for _ in range(n)])
        for nd in self.cl.nodes:
            self._watch_folds(nd)
        self.raft_stats = dict(elections=0, commit={})
        self.raft = []
        self.raft.extend(Raft(i, n, self.sim, self.nets[1], random.Random(seed * 100 + i), self.raft,
                              self.raft_stats) for i in range(n))
        self.raft_bal = [dict(ACCOUNTS) for _ in range(n)]
        self.raft_applied = [0] * n

        def arrive():
            if self.rate > 0:
                self.submit(self.rng.randrange(n), {"op": self.rng.choice(OPS),
                                                    "acct": self.rng.choice(list(ACCOUNTS)),
                                                    "amt": self.rng.randint(1, 60)})
            self.sim.at(self.rng.expovariate(max(self.rate, 0.5) / 1000.0), arrive)

        self.sim.at(WARM, arrive)
        self.sim.at(1000.0, self._sample)

    def _watch_folds(self, nd):
        """Record each own event's final outcome as the node folds it (outcome isn't returned by fold)."""
        led, fold = nd.ledger, nd.ledger.fold

        def wrapped(eid):
            ent = led.live[eid]
            op = ent[3] or {}  # None: a vote or a voided write
            ok = not op or apply_entry(dict(led.base), (0, 0, 0, op["op"], op["acct"], op.get("amt", 0)))
            oid = nd.store[eid].payload["id"]
            fold(eid)
            if ent[1] == nd.i and oid in self.ops:
                o = self.ops[oid]
                o["final"] = ok
                self._mark(oid, "fin")
                if op.get("op") == "withdraw_if":
                    self.cond_final += 1
                    self.reversals += ok != o["tent"]

        led.fold = wrapped

    def _mark(self, oid, key):
        o = self.ops.get(oid)
        if o is not None and o[key] is None:
            o[key] = self.sim.t
            self.done[key].append((self.sim.t, self.sim.t - o["t"]))

    # --- controls
    def submit(self, node, payload):
        oid = len(self.ops)
        op = {"id": oid, **payload}
        nd = self.cl.nodes[node]
        # tentative answer: the new event has the highest height here, so it replays last
        tent = apply_entry(nd.balances(), (0, 0, "", op["op"], op["acct"], op["amt"]))
        o = self.ops[oid] = dict(t=self.sim.t, node=node, payload=op, tent=tent, final=None,
                                 dur=None, fin=None, raft_ok=None)
        nd.emit(op)

        def client(i):  # Raft client retries on a random node until committed
            self.raft[i].client_submit(op)
            self.sim.at(1000.0, lambda: oid in self.raft_stats["commit"] or client(self.rng.randrange(self.n)))

        client(node)
        return o

    def set_net(self, base, jitter, loss):
        for net in self.nets:
            net.set(base, jitter, loss)

    def set_cut(self, group):
        self.cut_group = set(group or ())
        g = self.cut_group
        for net in self.nets:
            net.cut = (lambda a, b: (a in g) != (b in g)) if g else None

    def leader(self):
        """Newest-term node that thinks it leads; a cut-off minority can sit at a higher term."""
        ls = [x for x in self.raft if x.role == "L"]
        return max(ls, key=lambda x: x.term) if ls else None

    def step(self, ms):
        self.sim.run(self.sim.t + ms)
        for i, x in enumerate(self.raft):  # committed entries never change, so apply lazily
            while self.raft_applied[i] < x.commit:
                self.raft_applied[i] += 1
                op = x.log[self.raft_applied[i]][1]
                if op is not None:
                    ok = apply_entry(self.raft_bal[i], (0, 0, "", op["op"], op["acct"], op["amt"]))
                    o = self.ops.get(op["id"])
                    if o is not None and o["raft_ok"] is None:
                        o["raft_ok"] = ok

    # --- readouts
    def raft_lat(self, since):
        out = []
        for oid, t in reversed(self.raft_stats["commit"].items()):  # insertion order = commit order
            if t < since:
                break
            out.append(t - self.ops[oid]["t"])
        return out

    def _sample(self):
        t = self.sim.t
        for d in self.done.values():
            while d and d[0][0] < t - 6000:
                d.popleft()
        win = lambda k: [lat for td, lat in self.done[k] if td >= t - 5000]
        waiting = lambda k: sum(o[k] is None for o in self.ops.values())
        self.samples.append(dict(
            t=t, raft=p99(self.raft_lat(t - 5000)), dur=p99(win("dur")), fin=p99(win("fin")),
            raft_wait=sum(oid not in self.raft_stats["commit"] for oid in self.ops),
            dur_wait=waiting("dur"), fin_wait=waiting("fin"),
            raft_mem=max(len(x.log) + len(x.buf) for x in self.raft),
            rfsa_mem=max(len(nd.store) + len(nd.pending) for nd in self.cl.nodes),
            msgs=(self.nets[0].sent, self.nets[1].sent)))
        self.sim.at(1000.0, self._sample)

    def convergence(self):
        """(distinct RFSA balances across nodes, Raft logs agree up to the lowest commit)"""
        views = {json.dumps(nd.balances(), sort_keys=True) for nd in self.cl.nodes}
        c = min(x.commit for x in self.raft)
        ref = self.raft[0].log[:c + 1]
        return len(views), all(x.log[:c + 1] == ref for x in self.raft)


# ------------------------------------------------------------------------------------- window
BG, CARD, LINE, INK, DIM = "#0a0d14", "#121824", "#1f293d", "#e2e8f0", "#64748b"
RFSA, RAFT, FIN, BAD, OK, PAST = "#06b6d4", "#f59e0b", "#a855f7", "#f43f5e", "#10b981", "#3b82f6"
POS = [(.2, .25), (.55, .12), (.85, .45), (.6, .85), (.22, .75)]
MONO = ("Consolas", 9)


def run_window(args):
    import tkinter as tk
    from tkinter import ttk

    root = tk.Tk()
    root.title("RFSA vs Raft")
    root.configure(bg=BG)
    st = ttk.Style(root)
    st.theme_use("clam")
    st.configure(".", background=BG, foreground=INK, fieldbackground=CARD, font=("Segoe UI", 9))
    st.configure("TButton", background=CARD, bordercolor=LINE)
    st.map("TCombobox", fieldbackground=[("readonly", CARD)], foreground=[("readonly", INK)])
    st.configure("TEntry", foreground=INK)
    st.configure("Treeview", background=CARD, fieldbackground=CARD, foreground=INK, font=MONO, rowheight=18)
    st.configure("Treeview.Heading", background=LINE, foreground=DIM)
    st.configure("Big.TLabel", font=("Consolas", 13, "bold"))

    state = dict(eng=None, running=True, picked=None, mine=[])
    eng = lambda: state["eng"]

    # controls
    bar = ttk.Frame(root, padding=6)
    bar.pack(fill="x")
    knobs = {}
    for name, lo, hi, val in (("clients/s", 0, 100, args.rate), ("base ms", 1, 100, 5), ("jitter ms", 0, 300, 20),
                              ("loss %", 0, 40, 0), ("speed ×", 0.25, 8, 1)):
        ttk.Label(bar, text=name).pack(side="left", padx=(8, 2))
        v = tk.DoubleVar(value=val)
        ttk.Scale(bar, from_=lo, to=hi, variable=v, length=90).pack(side="left")
        lab = ttk.Label(bar, width=5, font=MONO)
        lab.pack(side="left")
        knobs[name] = (v, lab)

    def apply_knobs(*_):
        e = eng()
        e.rate = knobs["clients/s"][0].get()
        e.set_net(knobs["base ms"][0].get(), knobs["jitter ms"][0].get(), knobs["loss %"][0].get() / 100)
        for v, lab in knobs.values():
            lab.config(text=f"{v.get():.4g}")

    for v, _ in knobs.values():
        v.trace_add("write", apply_knobs)
    cut_lab = ttk.Label(bar, font=MONO, foreground=BAD)

    def cut(group):
        eng().set_cut(group)
        cut_lab.config(text=f"cut {{{','.join('N%d' % (i + 1) for i in sorted(group))}}}" if group else "")

    def pause():
        state["running"] = not state["running"]
        pbtn.config(text="Pause" if state["running"] else "Resume")

    def reset():
        state.update(eng=Engine(args.nodes, args.seed, args.rate), picked=None, mine=[])
        apply_knobs()
        cut_lab.config(text="")

    pbtn = ttk.Button(bar, text="Pause", command=pause)
    for w in (pbtn, ttk.Button(bar, text="Reset", command=reset),
              ttk.Button(bar, text="Cut off N4+N5", command=lambda: cut({3, 4})),
              ttk.Button(bar, text="Isolate Raft leader", command=lambda: eng().leader() and cut({eng().leader().i})),
              ttk.Button(bar, text="Heal", command=lambda: cut(set())), cut_lab):
        w.pack(side="left", padx=3)

    # headline numbers
    stats = ttk.Frame(root, padding=(6, 0))
    stats.pack(fill="x")
    cells = {}
    for key, title, color in (("ops", "client ops", INK), ("raft", "Raft commit p99", RAFT),
                              ("dur", "RFSA durable p99", RFSA), ("fin", "RFSA final p99", FIN),
                              ("rev", "tentative reversed", INK), ("conv", "replicas agree", INK)):
        f = ttk.Frame(stats, padding=6)
        f.pack(side="left", fill="x", expand=True)
        ttk.Label(f, text=title.upper(), foreground=DIM).pack(anchor="w")
        big = ttk.Label(f, style="Big.TLabel", foreground=color)
        big.pack(anchor="w")
        small = ttk.Label(f, foreground=DIM, font=MONO)
        small.pack(anchor="w")
        cells[key] = (big, small)

    # canvases
    grid = ttk.Frame(root, padding=6)
    grid.pack(fill="both", expand=True)
    for c in range(2):
        grid.columnconfigure(c, weight=1)
    mk = lambda r, c, h: (cv := tk.Canvas(grid, height=h, bg="#070a10", highlightthickness=1,
                                          highlightbackground=LINE)).grid(row=r, column=c, sticky="nsew", padx=3, pady=3) or cv
    topo_r, topo_f, hasse, log, ch_lat, ch_mem = mk(0, 0, 190), mk(0, 1, 190), mk(1, 0, 210), mk(1, 1, 210), mk(2, 0, 170), mk(2, 1, 170)

    # submit + tables
    sub = ttk.Frame(root, padding=6)
    sub.pack(fill="x")
    ttk.Label(sub, text="Submit at").pack(side="left")
    node_v, op_v, acct_v, amt_v = tk.StringVar(value="N1"), tk.StringVar(value="withdraw_if"), tk.StringVar(value="alice"), tk.StringVar(value="150")
    ttk.Combobox(sub, textvariable=node_v, values=[f"N{i + 1}" for i in range(args.nodes)], width=4, state="readonly").pack(side="left", padx=2)
    ttk.Combobox(sub, textvariable=op_v, values=OPS[:3], width=11, state="readonly").pack(side="left", padx=2)
    ttk.Combobox(sub, textvariable=acct_v, values=list(ACCOUNTS), width=6, state="readonly").pack(side="left", padx=2)
    ttk.Entry(sub, textvariable=amt_v, width=6).pack(side="left", padx=2)

    def submit():
        try:
            amt = max(0, int(amt_v.get()))
        except ValueError:
            return
        state["mine"].insert(0, eng().submit(int(node_v.get()[1:]) - 1, {"op": op_v.get(), "acct": acct_v.get(), "amt": amt}))
        del state["mine"][6:]

    ttk.Button(sub, text="Submit", command=submit).pack(side="left", padx=4)
    ttk.Label(sub, text="RFSA answers at the node at once; Raft answers once a majority has it.", foreground=DIM).pack(side="left", padx=8)

    tables = ttk.Frame(root, padding=6)
    tables.pack(fill="x")

    def table(cols, widths, h):
        t = ttk.Treeview(tables, columns=cols, show="headings", height=h)
        for c, w in zip(cols, widths):
            t.heading(c, text=c)
            t.column(c, width=w, anchor="w")
        t.pack(side="left", fill="x", expand=True, padx=3)
        return t

    mine_t = table(("#", "op", "at", "RFSA now", "durable", "final", "Raft"), (40, 150, 40, 80, 70, 120, 120), 6)
    nodes_t = table(("node", "RFSA balances", "unstable", "tips", "Raft balances", "role", "term", "commit/log"),
                    (40, 150, 60, 40, 150, 70, 40, 80), 6)

    # --- drawing
    def topology(cv, label):
        cv.delete("all")
        w, h = cv.winfo_width(), cv.winfo_height()
        e = eng()
        at = lambda i: (POS[i % 5][0] * w, POS[i % 5][1] * h)
        for a in range(e.n):
            for b in range(a + 1, e.n):
                cut_ = (a in e.cut_group) != (b in e.cut_group)
                cv.create_line(*at(a), *at(b), fill=BAD if cut_ else LINE, dash=(4, 4) if cut_ else ())
        for i in range(e.n):
            x, y = at(i)
            fill, r, text, under, ring = label(i)
            cv.create_oval(x - r, y - r, x + r, y + r, fill=fill, outline=ring or fill, width=2)
            cv.create_text(x, y, text=text, fill=INK, font=MONO)
            cv.create_text(x, y + r + 9, text=under, fill=DIM, font=MONO)

    hasse_pts = []

    def draw_hasse():
        cv, nd = hasse, eng().cl.nodes[0]
        cv.delete("all")
        w, h = cv.winfo_width(), cv.winfo_height()
        cv.create_text(6, 8, anchor="w", fill=DIM, font=MONO,
                       text="N1's unstable events · x = height, row = author · click: past (blue) / future (amber)")
        evs = list(nd.store.values()) + list(nd.pending.values())
        hasse_pts.clear()
        if not evs:
            return
        span = max(8, int((w - 40) / 30))
        hmax = max(ev.height for ev in evs)
        shown = {ev.id: ev for ev in evs if ev.height > hmax - span}
        kids = {}
        for ev in shown.values():
            for p in ev.parents:
                kids.setdefault(p, []).append(ev.id)

        def cone(start, nxt):
            seen, stack = set(), list(nxt(start))
            while stack:
                v = stack.pop()
                if v not in seen:
                    seen.add(v)
                    stack.extend(nxt(v))
            return seen

        pk = state["picked"] if state["picked"] in shown else None
        past = cone(pk, lambda v: shown[v].parents if v in shown else []) if pk else set()
        fut = cone(pk, lambda v: kids.get(v, [])) if pk else set()
        col, row = (w - 40) / span, (h - 24) / eng().n
        slot, pos = Counter(), {}
        for ev in sorted(shown.values(), key=lambda e: (e.height, e.author)):
            k = slot[ev.height, ev.author]
            slot[ev.height, ev.author] += 1
            pos[ev.id] = (30 + (ev.height - (hmax - span) - .5) * col + 5 * k, 20 + (ev.author + .5) * row + 5 * k)
        for i in range(eng().n):
            cv.create_text(4, 20 + (i + .5) * row, anchor="w", text=f"N{i + 1}", fill=DIM, font=MONO)
        for ev in shown.values():
            for p in ev.parents:
                if p in pos:
                    cv.create_line(*pos[ev.id], *pos[p], fill=LINE)
        for ev in shown.values():
            x, y = pos[ev.id]
            c = INK if ev.id == pk else PAST if ev.id in past else RAFT if ev.id in fut else RFSA
            cv.create_oval(x - 4, y - 4, x + 4, y + 4, fill=c, outline=BAD if ev.id in nd.pending else c)
            hasse_pts.append((x, y, ev))

    def pick(event):
        best = min(hasse_pts, key=lambda p: (p[0] - event.x) ** 2 + (p[1] - event.y) ** 2, default=None)
        state["picked"] = best[2].id if best and (best[0] - event.x) ** 2 + (best[1] - event.y) ** 2 < 150 else None

    hasse.bind("<Button-1>", pick)

    def draw_log():
        cv, e = log, eng()
        cv.delete("all")
        w, h = cv.winfo_width(), cv.winfo_height()
        owner = e.leader() or max(e.raft, key=lambda x: x.term)
        cv.create_text(6, 8, anchor="w", fill=DIM, font=MONO,
                       text=f"log at N{owner.i + 1} ({'leader' if owner.role == 'L' else 'no leader'}) · red = not committed yet")
        cols, rows = max(6, w // 46), 4
        cw, rh = w / cols, (h - 18) / rows
        lo = max(1, len(owner.log) - cols * rows)
        for k in range(lo, len(owner.log)):
            j = k - lo
            x, y = (j % cols) * cw, 18 + (j // cols) * rh
            term, op = owner.log[k]
            done = k <= owner.commit
            cv.create_rectangle(x + 2, y + 2, x + cw - 2, y + rh - 2, fill="#2a2110" if done else "#3a0f1b", outline="")
            cv.create_rectangle(x + 2, y + 2, x + cw - 2, y + 5, fill="#%02x%02x%02x" % ((term * 97) % 200 + 55, (term * 57) % 200 + 55, 120), outline="")
            cv.create_text(x + 5, y + 14, anchor="w", text=str(k), fill=RAFT if done else BAD, font=MONO)
            cv.create_text(x + 5, y + 28, anchor="w", text=f"#{op['id']}" if op else "no-op", fill=DIM, font=MONO)
            cv.create_text(x + 5, y + 42, anchor="w", text=f"T{term}", fill=DIM, font=MONO)

    def chart(cv, title, series):
        cv.delete("all")
        w, h = cv.winfo_width(), cv.winfo_height()
        vals = [v for _, s, _ in series for v in s if v is not None]
        top = max([10] + vals) * 1.1
        for g in range(5):
            y = h - 14 - (h - 34) * g / 4
            cv.create_line(36, y, w, y, fill=LINE)
            cv.create_text(32, y, anchor="e", text=str(round(top * g / 4)), fill=DIM, font=MONO)
        x0 = 40
        for name, s, color in series:
            cv.create_text(x0, 9, anchor="w", text="— " + name, fill=color, font=MONO)
            x0 += 8 * len(name) + 30
            s = list(s)[-60:]
            pts = []
            for i, v in enumerate(s):
                if v is None:
                    if len(pts) > 2:
                        cv.create_line(*pts, fill=color, width=2)
                    pts = []
                    continue
                pts += [36 + (w - 40) * (i + 60 - len(s)) / 59, h - 14 - (h - 34) * v / top]
            if len(pts) > 2:
                cv.create_line(*pts, fill=color, width=2)
        cv.create_text(w - 4, h - 4, anchor="se", text=title, fill=DIM, font=MONO)

    ms = lambda v: "–" if v is None else f"{v:.0f} ms"

    def panels():
        e = eng()
        s = e.samples[-1] if e.samples else {}
        views, raft_ok = e.convergence()
        ldr = e.leader()
        cells["ops"][0].config(text=f"{len(e.ops):,}")
        cells["ops"][1].config(text=f"t = {e.sim.t / 1000:.1f} s · {e.raft_stats['elections']} elections")
        cells["raft"][0].config(text=ms(s.get("raft")))
        cells["raft"][1].config(text=f"{s.get('raft_wait', 0)} waiting · " + (f"leader N{ldr.i + 1} T{ldr.term}" if ldr else "NO LEADER"))
        cells["dur"][0].config(text=ms(s.get("dur")))
        cells["dur"][1].config(text=f"{s.get('dur_wait', 0)} waiting")
        cells["fin"][0].config(text=ms(s.get("fin")))
        cells["fin"][1].config(text=f"{s.get('fin_wait', 0)} not final yet")
        pct = 100 * e.reversals / e.cond_final if e.cond_final else 0.0
        cells["rev"][0].config(text=f"{pct:.1f}%", foreground=BAD if e.reversals else OK)
        cells["rev"][1].config(text=f"{e.reversals} of {e.cond_final} withdraw_if")
        cells["conv"][0].config(text="yes" if views == 1 and raft_ok else f"{views} views", foreground=OK if views == 1 and raft_ok else RFSA)
        cells["conv"][1].config(text=f"RFSA {'identical' if views == 1 else 'converging'} · Raft logs {'agree' if raft_ok else 'DIVERGED'}")
        S = list(e.samples)
        chart(ch_lat, "p99 latency, last 5 s (ms) · 60 s window",
              [("Raft commit", [x["raft"] for x in S], RAFT), ("RFSA durable", [x["dur"] for x in S], RFSA),
               ("RFSA final", [x["fin"] for x in S], FIN)])
        chart(ch_mem, "entries in memory, worst node · this Raft has no snapshots",
              [("Raft log", [x["raft_mem"] for x in S], RAFT), ("RFSA unstable", [x["rfsa_mem"] for x in S], RFSA)])
        nodes_t.delete(*nodes_t.get_children())
        for i, (nd, r) in enumerate(zip(e.cl.nodes, e.raft)):
            bal = nd.balances()
            nodes_t.insert("", "end", values=(f"N{i + 1}", f"alice {bal['alice']} · bob {bal['bob']}", len(nd.store) + len(nd.pending),
                                              len(nd.tips), f"alice {e.raft_bal[i]['alice']} · bob {e.raft_bal[i]['bob']}",
                                              {"L": "leader", "F": "follower", "C": "candidate"}[r.role], r.term, f"{r.commit}/{len(r.log) - 1}"))
        mine_t.delete(*mine_t.get_children())
        yn = lambda v: "…" if v is None else "ok" if v else "refused"
        for o in state["mine"]:
            late = lambda k: "waiting" if o[k] is None else f"{o[k] - o['t']:.0f} ms"
            commit = e.raft_stats["commit"].get(o["payload"]["id"])
            flip = " REVERSED" if o["final"] is not None and o["final"] != o["tent"] else ""
            p = o["payload"]
            mine_t.insert("", "end", values=(p["id"], f"{p['op']}({p['acct']}, {p['amt']})", f"N{o['node'] + 1}", yn(o["tent"]) + " · 0 ms",
                                             late("dur"), "waiting" if o["final"] is None else f"{yn(o['final'])} · {late('fin')}{flip}",
                                             "waiting" if commit is None else f"{yn(o['raft_ok'])} · {commit - o['t']:.0f} ms"))

    tick_n = [0]

    def tick():
        e = eng()
        if state["running"]:
            e.step(50 * knobs["speed ×"][0].get())
        ldr = e.leader()
        sent = e.samples[-1]["msgs"] if e.samples else (0, 0)
        topology(topo_r, lambda i: ("#0e7490", 14, f"N{i + 1}", f"{len(e.cl.nodes[i].store)} unstable", None))
        topo_r.create_text(6, 8, anchor="w", text=f"RFSA · leaderless · {sent[0]:,} msgs", fill=RFSA, font=MONO)
        topology(topo_f, lambda i: ("#b45309" if ldr is e.raft[i] else "#86198f" if e.raft[i].role == "C" else "#334155",
                                    17 if ldr is e.raft[i] else 14, ("L" if ldr is e.raft[i] else "N") + str(i + 1),
                                    f"T{e.raft[i].term} c{e.raft[i].commit}", "#fbbf24" if ldr is e.raft[i] else None))
        topo_f.create_text(6, 8, anchor="w", text=f"Raft · single leader · {sent[1]:,} msgs", fill=RAFT, font=MONO)
        draw_hasse()
        draw_log()
        tick_n[0] += 1
        if tick_n[0] % 5 == 0:
            panels()
        root.after(50, tick)

    reset()
    root.after(100, tick)
    root.mainloop()


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--nodes", type=int, default=5, choices=range(3, 6), help="cluster size (3-5)")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--rate", type=float, default=20.0, help="client ops per second")
    run_window(ap.parse_args(argv))


if __name__ == "__main__":
    main()
