"""Lock-free replicated ledger on RFSAAgent.

delta_Rel only unions events into a log, so it commutes on concurrent events by construction.
Balances are the replay of that log in a canonical order (sum of vector clock, agent, id),
which extends the causal order. Conflicting concurrent ops (e.g. two withdraw_if racing for
the same funds) therefore resolve identically on every node, with no coordination. Events
that are causally stable (every peer is known to have seen them) fold into a checkpoint,
so the log stays bounded.

Payloads: {"op": deposit|withdraw|withdraw_if|noop, "acct": str, "amt": int}.
withdraw may overdraw; withdraw_if is rejected when funds are short at its place in the order.
A node's *tentative* balance can change when a concurrent, earlier-ordered event arrives.
"""
from __future__ import annotations

from dataclasses import dataclass

import numpy as np

from ..agents.base import RFSAAgent
from ..agents.router import Router
from .network import Network
from .runner import Runner

# entry = (sum(vc), agent, event_id, op, acct, amt, vc): sorts into the canonical order
SUM, OP, ACCT, AMT, VC = 0, 3, 4, 5, 6


def apply_entry(bal: dict, ent: tuple) -> bool:
    """Apply in place; False only for a rejected withdraw_if."""
    op, acct, amt = ent[OP], ent[ACCT], ent[AMT]
    if op == "deposit":
        bal[acct] += amt
    elif op == "withdraw" or (op == "withdraw_if" and bal[acct] >= amt):
        bal[acct] -= amt
    elif op == "withdraw_if":
        return False
    return True


@dataclass(frozen=True)
class Ledger:
    base: tuple                     # checkpoint of the stable prefix: ((acct, balance), ...)
    live: frozenset = frozenset()   # entries not yet causally stable

    def balances(self) -> dict:
        bal = dict(self.base)
        for ent in sorted(self.live):
            apply_entry(bal, ent)
        return bal

    def outcomes(self) -> dict:
        """event_id -> accepted?, for the live (still tentative) entries."""
        bal = dict(self.base)
        return {ent[2]: apply_entry(bal, ent) for ent in sorted(self.live)}

    def compact(self, known: np.ndarray) -> "Ledger":
        """Fold the longest canonical prefix whose entries every node is known to have seen."""
        live, bal, i = sorted(self.live), dict(self.base), 0
        while i < len(live) and np.all(known >= live[i][VC]):
            apply_entry(bal, live[i])
            i += 1
        return Ledger(tuple(sorted(bal.items())), frozenset(live[i:])) if i else self


def ledger_delta(q: Ledger, evs):
    for e in evs:
        p = e.payload
        ent = (int(e.vector_clock.sum()), e.agent_id, e.event_id,
               p["op"], p.get("acct"), p.get("amt", 0), tuple(int(x) for x in e.vector_clock))
        q = Ledger(q.base, q.live | {ent})
    return q, []


def naive_delta(q: dict, evs):
    """Apply-on-arrival baseline: correct for deposit/withdraw, order-dependent for withdraw_if."""
    q = dict(q)
    for e in evs:
        apply_entry(q, (0, 0, "", e.payload["op"], e.payload.get("acct"), e.payload.get("amt", 0), ()))
    return q, []


class LedgerNode(RFSAAgent):
    def __init__(self, agent_id: int, n: int, accounts: dict, record: bool = False, **kw):
        super().__init__(agent_id, n, ledger_delta, Ledger(tuple(sorted(accounts.items()))), **kw)
        self.known = np.zeros((n, n), dtype=np.int64)  # last clock delivered from each node
        self.emitted = [] if record else None          # test oracle only; unbounded
        self.autocompact = True                        # False: caller invokes compact_now()

    def compact_now(self):
        self.known[self.id] = self.clock
        self.q = self.q.compact(self.known)

    def _apply(self, e):
        self.known[e.agent_id] = e.vector_clock
        outs = super()._apply(e)
        if self.autocompact:
            self.compact_now()
        if self.emitted is not None and e.agent_id == self.id:
            self.emitted.append(e)
        return outs

    @property
    def balances(self) -> dict:
        return self.q.balances()


def simulate(n=5, steps=400, seed=0, jitter=3.0, dmax=3, accounts=None, record=False):
    """Every node emits each step: a random transaction or a noop heartbeat (drives stability)."""
    accounts = accounts or {"alice": 100, "bob": 100}
    nodes = [LedgerNode(i, n, accounts, record=record, dmax=dmax) for i in range(n)]

    def policy(a, step, rng):
        if rng.random() < 0.5:
            return {"op": "noop"}
        return {"op": rng.choice(["deposit", "withdraw", "withdraw_if", "withdraw_if"]),
                "acct": rng.choice(list(accounts)), "amt": rng.randint(1, 60)}

    r = Runner(nodes, Network(0.5, jitter, seed), policy, seed=seed)
    r.run(steps)
    r.drain()
    return nodes, r


def main():
    # 3 nodes: A and B transact concurrently on a shared balance, C hears them out of order
    acc = {"acct": 100}
    A, B, C = (LedgerNode(i, 3, acc) for i in range(3))
    t1 = A.emit({"op": "withdraw_if", "acct": "acct", "amt": 80})[0]
    t2 = B.emit({"op": "withdraw_if", "acct": "acct", "amt": 50})[0]
    print("concurrent:", Router.audit(ledger_delta, A.q, [t1, t2]) == [], "(ledger commutes)",
          "| naive commutes:", not Router.audit(naive_delta, {"acct": 100}, [t1, t2]))
    for node, evs in ((C, (t2, t1)), (A, (t2,)), (B, (t1,))):
        for e in evs:
            node.receive(e)
    print({n.id: n.balances for n in (A, B, C)})
    nodes, _ = simulate()
    print("5 nodes, jittered network:", {n.id: n.balances for n in nodes},
          "max live log:", max(len(n.q.live) for n in nodes))


if __name__ == "__main__":
    main()
