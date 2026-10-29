"""Replicated account ledger: a checkpoint of the stable prefix plus unstable entries, replayed in
canonical order. Every node that holds the same entries computes the same balances."""
from __future__ import annotations

# entry = (order key, author, event_id, op, acct, amt, ...); tuples sort into the canonical order.
# DAG: key = height. Vector-clock ledger (sim.microkernel_sim): key = sum(vc), with vc appended.
OP, ACCT, AMT = 3, 4, 5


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


class Ledger:
    """live: event_id -> (height, author, event_id, op, acct, amt), sorted = canonical order."""

    def __init__(self, accounts: dict):
        self.base, self.live = dict(accounts), {}

    def add(self, ev):
        p = ev.payload
        self.live[ev.id] = (ev.height, ev.author, ev.id, p["op"], p.get("acct"), p.get("amt", 0))

    def void(self, eid):
        """An evicted node's write past its cut: it stays in the order but has no effect."""
        self.live[eid] = self.live[eid][:OP] + ("void",) + self.live[eid][OP + 1:]

    def fold(self, eid):
        """Move a stable entry into the checkpoint. Callers fold in canonical order."""
        apply_entry(self.base, self.live.pop(eid))

    def balances(self) -> dict:
        bal = dict(self.base)
        for ent in sorted(self.live.values()):
            apply_entry(bal, ent)
        return bal
