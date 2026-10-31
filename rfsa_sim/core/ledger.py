"""A replicated state machine's checkpoint (every stable operation applied) plus the unstable
operations, replayed on a copy in canonical order. Every node that holds the same entries computes
the same state. The bank ledger is the state machine the contract scenarios run."""
from __future__ import annotations

import copy
import json

# entry = (order key, author, event_id, op, acct, amt, ...); tuples sort into the canonical order.
# DAG: key = height. Vector-clock ledger (sim.microkernel_sim): key = sum(vc), with vc appended.
OP, ACCT, AMT = 3, 4, 5
MAX_AMT = 10**12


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


class Rejected(Exception):
    """apply refuses an operation: the state is unchanged, a no-op on every replica."""


class StateMachine:
    """What the replica needs from the application (Rust: rfsa-daemon's sm::StateMachine). An
    operation is an event payload (a dict; "op": "evict" is reserved for membership votes)."""

    def apply(self, op):
        """Deterministic; raise Rejected to make op a no-op."""
        raise NotImplementedError

    def clone(self):
        return copy.deepcopy(self)

    def snapshot(self) -> bytes:
        return json.dumps(self).encode()

    def restore(self, data: bytes):
        raise NotImplementedError

    def wire_size(self):
        """Bytes the state costs in a snapshot, for bandwidth accounting."""
        return len(self.snapshot())


class BankLedger(dict, StateMachine):
    """Balances by account; ops {"op": deposit | withdraw | withdraw_if, "acct", "amt"}."""

    def apply(self, op):
        if op.get("acct") not in self or not 0 <= op.get("amt", 0) <= MAX_AMT:
            raise Rejected(f"bad account or amount: {op}")
        apply_entry(self, (0, 0, 0, op["op"], op["acct"], op.get("amt", 0)))

    def clone(self):
        return BankLedger(self)

    def restore(self, data):
        self.clear()
        self.update(json.loads(data))

    def wire_size(self):
        return 16 * len(self)  # the cost model contract_golden.json pins


def _apply(sm, op):
    if op is not None:
        try:
            sm.apply(op)
        except Rejected:
            pass


class Ledger:
    """live: event_id -> (height, author, event_id, op), sorted = canonical order (ids are unique);
    op is None for a membership vote or a voided write. folded: the greatest (height, author, id)
    in the checkpoint, () before any."""

    def __init__(self, sm: StateMachine):
        self.base, self.live, self.folded = sm, {}, ()

    def add(self, ev):
        op = None if ev.payload.get("op") == "evict" else ev.payload
        self.live[ev.id] = (ev.height, ev.author, ev.id, op)

    def void(self, eid):
        """An evicted node's write past its cut: it stays in the order but has no effect."""
        self.live[eid] = self.live[eid][:OP] + (None,)

    def fold(self, eid):
        """Move a stable entry into the checkpoint. Callers fold in canonical order."""
        ent = self.live.pop(eid)
        self.folded = max(self.folded, ent[:OP])
        _apply(self.base, ent[OP])

    def drop(self, eid):
        """Remove a no-op entry out of order (a gone event): it changes nothing, and it must not
        move `folded`, which only stable entries may."""
        del self.live[eid]

    def state(self):
        s = self.base.clone()
        for ent in sorted(self.live.values()):
            _apply(s, ent[OP])
        return s
