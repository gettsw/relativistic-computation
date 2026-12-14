"""Reference replica: content-addressed causal DAG, local frontiers, pull-based sync.

  event     (author, seq, height, parent hashes, payload); id = first 16 bytes of
            SHA-256(json.dumps([author, seq, height, parents, payload], sort_keys=True)), as hex
  refs      every reference to an event, a parent in an event or a tip in a frontier advert, carries
            its [author, seq, height] next to its id (not hashed: the cluster key covers it in
            transit). An author's events fold in seq order (each one descends from the one before),
            so a node keeps the highest seq it has folded from each author. A reference is settled
            if its seq is at or below that, or it is void for good (gone): what it names is folded or
            a no-op. A settled reference counts as present, so a node keeps no ids beyond its store.
            (Not the checkpoint's greatest key: a node back from an old snapshot writes new events
            below it.) A node that lost its --data must come back as a new node (--join): it would
            reuse seqs
  delivery  an event is delivered once each parent is stored here or settled; children wait in
            `pending`. An arriving event that is itself settled is a duplicate or a no-op: dropped
  recovery  a missing parent is fetched by hash after `fetch_after` ms, retried every `rtx` ms,
            first from whoever sent the child, then round-robin over the other peers
  frontier  every `hb` ms each node sends its tips to every peer (replaces heartbeats + acks).
            Unknown tips trigger a sync: send my tips, get back everything beyond them
  stability j holds e  <=>  e is an ancestor of j's advertised tips (walked once every tip is
            delivered here). Stable entries fold into the state machine's checkpoint in canonical
            order (height, author, id) and leave memory; nothing else is ever pruned. A gone event
            doesn't hold folding up (it is a no-op, and peers that know it is gone hold no copy, so
            it may never be stable), and doesn't move the checkpoint's greatest key, which only
            stable events may. It stays stored until the vote that brought its author back has
            folded: until every member holds that vote, one may not know the event is gone, and
            need it
  app       payloads other than votes are operations of a pluggable state machine (core/ledger.py
            StateMachine; the contract scenarios run the bank ledger). Snapshots carry its
            snapshot() bytes and joiners restore() them
  members   with t_evict set, a node votes out peers it hasn't heard from for t_evict ms (a vote is
            an event: {"op": "evict", "epoch": k, "out": [[peer, highest seq seen from it], ...]}).
            Epoch k's change is decided once every node staying in voted for the same out-set, and
            at least quorum(n) must stay, so two decisions can't both win. An evicted node's writes
            past the cut (the lowest seq its voters had seen) become no-ops everywhere, and
            stability stops waiting for it. Until then nothing a pending vote hasn't seen is folded
  rejoin    a member that hears from an evicted node sends it a snapshot of its state. The node
            installs it and, at its next advert (a daemon saves it first), votes itself back in;
            members second that vote, and until the decision the server and the seconders keep
            holding events for it. A node that has folded further
            than the snapshot keeps its own checkpoint, so a checkpoint never goes backwards, and
            events it held that the snapshot lacks are offered again after it installs (it may have
            advertised them, and peers may have folded them on the strength of that): others', and
            its own votes. Its writes past the cut are gone once its vote back in arrives: settled
            everywhere. An evicted node refuses writes until it is back in, so its next write
            descends from every staying member's vote, and so from all each had folded by then;
            after voting, a member folds nothing the returning node hasn't seen until the epoch
            ends. A node's vote in an epoch is its vote event: a restarted node doesn't vote again
  join      a new node knows only a seed's address and has no id. It sends "hello" (its address)
            until it holds a snapshot. Members pass the hello to the sponsor, the lowest-id member,
            which votes to add the address ({"op": "evict", ..., "add": [addr]}, out unchanged);
            members second it. On the decision every node appends the address to its peer list,
            so the newcomer gets the same id everywhere, and any member then serves it a snapshot.
            A decision needs a majority of the current members (not of every id ever assigned):
            two decisions in one epoch would each need a majority of the same set, so they share a
            voter, and nobody votes twice in an epoch
  dead      an epoch is dead once no change can win it any more: every change voted for has a
            member it needs who voted otherwise, and too few members are left to vote for a new
            one. Votes are final, so once dead it stays dead, and dead excludes decided. Every node
            then moves to the next epoch with no change. A member whose vote was not the lowest-id
            voter's waits DEFER adverts before proposing again, so the same race doesn't repeat;
            nodes asking back in ask again in id order, DEFER adverts apart.
            Seconding comes first: a member seconds an open admission or return unless a member it
            needs has been quiet for QUIET * t_evict (its vote may never come), and an eviction of
            nodes it also finds silent that leaves no quiet member. Failing that, once no member is
            quiet without being silent for t_evict, it votes out the silent ones together (two nodes
            lost at once: voting out one alone would need the other's vote, which never comes);
            or, if an open vote would evict a member it still hears, votes for no change: else that
            vote stays open, and holds back the folding of that member's events, for good.
            The sponsor admits no one while a member is quiet or another vote is open: evictions
            first, since an admission needs every member's vote. Still open: if a member dies
            after every other member has seconded a change that needs its vote, that epoch never
            ends (no vote is final enough to prove it dead)
  retire    with t_retire set, a node that has been out that long is retired by vote ({"op":
            "evict", ..., "retire": [j]}, out unchanged; members second it). Its void gap closes for
            good, so everything it wrote past its cut is gone, settled everywhere: pending events
            stop waiting for parents and fetches stop. Its address becomes "" in peers: nothing is
            sent to it, and its messages count as a stranger's. It comes back only by joining, as a
            new node with a new id (the address is free again)
  addresses peers[j] is node j's address, a string. In the simulator node k's address is str(k),
            so spares must be admitted in index order for ids to match cluster indices
"""
from __future__ import annotations

import hashlib
import json
from collections import defaultdict

from .ledger import Ledger
from .prune import is_stable

HASH = 16  # bytes per event id
DEFER = 3  # adverts a member waits before proposing again after a dead epoch it didn't lead
QUIET = 0.25  # of t_evict: a member this long silent may be dying, so changes that need it wait
RETIRED = 1 << 53  # a retired node's void gap ends here: it never comes back under its id


def quorum(n):
    return n // 2 + 1  # any two quorums share a node


def change(ev):
    """What a vote proposes: the next out-set, the addresses to admit, the out nodes to retire."""
    return (frozenset(j for j, _ in ev.payload["out"]), tuple(ev.payload.get("add", ())),
            frozenset(ev.payload.get("retire", ())))


REF = 12  # bytes for a reference's [author, seq, height], next to its id


class CausalEvent:
    __slots__ = ("id", "author", "seq", "height", "parents", "payload", "refs")

    def __init__(self, author, seq, height, parents, payload, refs=()):
        """refs[k] = [author, seq, height] of parents[k]; not part of the id."""
        self.author, self.seq, self.height, self.parents, self.payload = author, seq, height, parents, payload
        self.refs = list(refs)
        raw = json.dumps([author, seq, height, parents, payload], sort_keys=True).encode()
        self.id = hashlib.sha256(raw).hexdigest()[:2 * HASH]

    def ref(self):
        return [self.author, self.seq, self.height]

    def size(self):  # id + author/seq/height + parent references + payload
        return HASH + 16 + (HASH + REF) * len(self.parents) + 32


class Cluster:
    """What the nodes share: event loop, transport, timing, delivery hook, counters."""

    def __init__(self, n, sim, net, sm, fetch_after=0.0, rtx=200.0, hook=None, t_evict=None, spares=0,
                 t_retire=None, node=None):
        """sm: the StateMachine every node starts from a copy of. spares: extra nodes, outside the
        cluster at first, that ask node 0 to let them join. node: the replica class (Node)."""
        self.sim, self.net, self.fetch_after, self.rtx, self.t_evict = sim, net, fetch_after, rtx, t_evict
        self.t_retire = t_retire  # retire a node out this long (None: never)
        self.hook = hook or (lambda i, ev: None)  # hook(node index, event) on every delivery
        self.stats = defaultdict(int)
        self.stats.update(parents=[], attempts=[], fold_lag_h=[])
        self.nodes = [(node or Node)(i, n, self, sm.clone()) for i in range(n)]
        self.nodes += [Node(None, 0, self, sm.clone(), addr=str(k), join="0") for k in range(n, n + spares)]

    def start(self, hb, offsets):
        """offsets[i] = (first advert, first compaction) delay; then every hb / 50 ms."""
        def every(dt, fn):
            fn()
            self.sim.at(dt, lambda: every(dt, fn))

        for nd, (adv, cmp) in zip(self.nodes, offsets):
            self.sim.at(adv, lambda nd=nd: every(hb, nd.advertise))
            self.sim.at(cmp, lambda nd=nd: every(50.0, nd.compact))


class Node:
    def __init__(self, i, n, cl, sm, addr=None, join=None):
        """i=None with join=a seed's address: a new node asking to join."""
        self.i, self.n, self.cl = i, n, cl
        self.addr, self.joining = addr if addr is not None else str(i), join
        self.peers = [str(j) for j in range(n)]  # peers[j]: node j's address
        self.store = {}                    # id -> event, every delivered event until stable
        self.count = 0                     # events delivered here, stable or not
        self.fseq = {}                     # author -> highest seq folded here
        self.pending = {}                  # id -> event waiting for parents
        self.waiting = defaultdict(list)   # missing parent id -> waiting child ids
        self.requested = {}                # missing id -> fetch attempts so far
        self.last_sync = -1e9              # time of this node's last sync request
        self.tips = {}                     # id -> [author, seq, height]: the local frontier
        self.max_h = self.seq = 0
        self.known = [set() for _ in range(n)]  # known[j]: unstable ids j is known to hold
        self.ledger = Ledger(sm)
        self.top = [0] * n                 # highest seq delivered from each author
        self.heard = [0.0] * n             # when each peer was last heard from
        self.epoch, self.out = 0, set()    # membership changes decided so far; who is evicted
        self.votes = {}                    # epoch -> {voter: vote event}
        self.my_vote = None                # (out, add, retire) this node voted for in the current epoch
        self.outed = {}                    # out node -> when this node saw it voted out
        self.defer = 0                     # adverts left before it may propose again (dead epochs)
        self.reask = False                 # evicted, asking back in: ask again once defer runs out
        self.pinned, self.served = set(), {}  # evicted peers sent a snapshot; when
        self.void = {}                     # author -> [[lo, hi, epoch]]: seqs lo < s < hi are no-ops

    # --- sending
    def send(self, j, kind, msg, size):
        if self.peers[j]:  # "": retired
            self.send_to(self.peers[j], kind, msg, size)

    def send_to(self, addr, kind, msg, size):
        cl, dst, src = self.cl, int(addr), self.i  # the sender's id when it sends, None while joining
        cl.net.send(lambda m: cl.nodes[dst].on_msg(src, kind, m), msg, int(self.addr), dst, size, kind)

    def emit(self, payload):
        if self.i in self.out and payload.get("op") != "evict":
            return  # evicted: writes are refused until it is back in (so is a daemon's ingress)
        self.seq += 1
        parents = sorted(self.tips)
        height = 1 + max((r[2] for r in self.tips.values()), default=0)
        ev = CausalEvent(self.i, self.seq, height, parents, payload, [self.tips[p] for p in parents])
        self.cl.stats["parents"].append(len(parents))
        self.deliver(ev)
        for j in range(self.n):
            if j != self.i:
                self.send(j, "event", ev, ev.size())

    def advertise(self):
        if self.i is None:  # still joining: ask again until a snapshot arrives
            self.send_to(self.joining, "hello", self.addr, len(self.addr) + 8)
            return
        self.defer = max(0, self.defer - 1)
        if self.reask and not self.defer:
            self.reask = False
            if self.i in self.out and self.my_vote is None:
                self.vote(self.out - {self.i})
        tips = [[t, *r] for t, r in self.tips.items()]
        for j in range(self.n):
            if j != self.i:
                self.send(j, "frontier", tips, (HASH + REF) * len(tips) + 8)
        self.check_members()

    # --- membership
    def members(self):
        return [j for j in range(self.n) if j not in self.out]

    def silent(self, frac=1.0):
        """Members this node hasn't heard from for longer than frac * t_evict."""
        if self.cl.t_evict is None:
            return set()
        t = self.cl.sim.t
        return {j for j in self.members() if j != self.i and t - self.heard[j] > frac * self.cl.t_evict}

    def others_voted(self):
        return any(v != self.i for v in self.votes.get(self.epoch, {}))

    def check_members(self):
        """Second an open change if this node agrees; otherwise vote out peers silent for longer
        than t_evict, if enough members remain to decide it and no other member has gone quiet;
        otherwise, if an open vote would evict a member this node still hears, vote for no change,
        so the epoch can end.

        A quiet member is likely cut off too (two nodes lost at once): voting before it is silent
        long enough to go with the rest leaves a change that needs its vote, which never comes."""
        if self.cl.t_evict is None or self.my_vote is not None or self.i in self.out:
            return
        self.tally()
        if self.my_vote is not None:
            return
        out = self.out | self.silent()
        mem = self.members()
        if (out != self.out and not self.defer and self.silent(QUIET) <= out
                and len([j for j in mem if j not in out]) >= quorum(len(mem))):
            self.vote(out)
            return
        t, retire = self.cl.sim.t, self.retirable()
        if self.cl.t_retire is not None and not self.defer and not self.others_voted():
            old = {j for j in retire if t - self.outed.get(j, t) > self.cl.t_retire}
            if old:
                self.vote(self.out, retire=old)
                return
        hears = set(mem) - self.silent(QUIET)
        if any({j for j, _ in ev.payload["out"]} & hears for ev in self.votes.get(self.epoch, {}).values()):
            self.vote(self.out)

    def retirable(self):
        """Out nodes not retired and not asking back in."""
        return {j for j in self.out if self.peers[j] and any(g[1] is None for g in self.void.get(j, []))}

    def vote(self, out, add=(), retire=()):
        self.my_vote = (frozenset(out), tuple(add), frozenset(retire))
        payload = {"op": "evict", "epoch": self.epoch, "out": [[j, self.top[j]] for j in sorted(out)]}
        if add:
            payload["add"] = list(add)
        if retire:
            payload["retire"] = sorted(retire)
        self.emit(payload)

    def tally(self):
        """Apply each decided membership change in epoch order; second a peer asking back in, or
        the sponsor's vote to add a node."""
        while True:
            vs = self.votes.get(self.epoch, {})
            keys = {v: change(ev) for v, ev in vs.items()}
            mem = self.members()
            won = next((k for k in keys.values() if len([j for j in mem if j not in k[0]]) >= quorum(len(mem))
                        and all(keys.get(j) == k for j in mem if j not in k[0])), None)
            if won is not None:
                self.decide(won, vs)
                continue
            if self.dead(keys, mem):
                self.die(keys, mem)
                continue
            # second: a peer asking back in or the sponsor's admission, unless a member they need has
            # gone quiet (its vote may never come); an eviction this node agrees with that leaves no
            # quiet member to vote; a retirement
            evict, quiet, none = self.out | self.silent(), self.silent(QUIET), frozenset()
            back = next((v for v in sorted(keys) if (v in self.out and keys[v] == (frozenset(self.out - {v}), (), none)
                                                     or v in mem and keys[v][1] and keys[v][0] == self.out
                                                     and not keys[v][2])
                         and not quiet
                         or v in mem and keys[v][1:] == ((), none) and self.out < keys[v][0] <= evict
                         and quiet <= keys[v][0]
                         or v in mem and keys[v][:2] == (self.out, ()) and keys[v][2] and keys[v][2] <= self.retirable()),
                        None)
            if back is not None and self.my_vote is None and self.i not in self.out:
                self.vote(*keys[back])
                continue
            return

    def dead(self, keys, mem):
        """No change can win this epoch any more: each one voted for needs a member who voted
        otherwise, and fewer than a quorum of members are left to vote for a new one."""
        def lost(k):
            return any(keys.get(j, k) != k for j in mem if j not in k[0])
        return all(lost(k) for k in keys.values()) and len([j for j in mem if j not in keys]) < quorum(len(mem))

    def die(self, keys, mem):
        """Move on from a dead epoch with no change. A node asking back in asks again: the lowest-id
        one at once, each other one DEFER adverts later per place behind it, so members second the
        first one's vote before the others' arrive and two returns don't split the epoch again."""
        self.cl.stats["dead_epochs"] += 1
        lead = keys[min(v for v in keys if v in mem)] if any(v in mem for v in keys) else None
        mine, back = self.my_vote, (frozenset(self.out - {self.i}), (), frozenset())
        askers = sorted(v for v in keys if v in self.out and keys[v] == (frozenset(self.out - {v}), (), frozenset()))
        self.votes.pop(self.epoch, None)
        self.epoch, self.my_vote = self.epoch + 1, None
        self.defer = DEFER if mine is not None and mine != lead else 0
        if self.i in self.out and mine == back:
            place = askers.index(self.i) if self.i in askers else 0
            if place:
                self.defer, self.reask = DEFER * place, True
            else:
                self.vote(self.out - {self.i})

    def decide(self, key, vs):
        out, add, retire = key
        stay = [v for v in self.members() if v not in out]
        for j in sorted(out - self.out):  # only what every voter had seen from j still counts
            cut = min(dict(vs[v].payload["out"])[j] for v in stay)
            # j's vote back in may be here already, delivered with the votes that put it out
            back = [later[j].seq for e, later in self.votes.items() if e > self.epoch and j in later]
            hi = min(back, default=None)
            self.void.setdefault(j, []).append([cut, hi, self.epoch])
            for eid, ent in list(self.ledger.live.items()):
                if ent[1] == j and cut < self.store[eid].seq and (hi is None or self.store[eid].seq < hi):
                    self.ledger.void(eid)
            self.outed[j] = self.cl.sim.t
        for j in sorted(retire):  # its gap closes for good: all it wrote past the cut is gone
            for g in self.void[j]:
                if g[1] is None:
                    g[1] = RETIRED
            self.peers[j] = ""
            self.outed.pop(j, None)
        for a in add:  # the same order everywhere, so the same id everywhere
            if a not in self.peers:
                self.peers.append(a)
                self.n += 1
                self.known.append(set())
                self.top.append(0)
                self.heard.append(self.cl.sim.t)
        self.votes.pop(self.epoch, None)
        self.out, self.epoch, self.my_vote, self.pinned = set(out), self.epoch + 1, None, set()
        self.outed = {j: t for j, t in self.outed.items() if j in self.out}

    def on_hello(self, addr):
        """A node asking to join (or a new member still waiting for its snapshot)."""
        if self.i is None or self.i in self.out:
            return
        if addr in self.peers:  # admitted: send it the state to start from
            j = self.peers.index(addr)
            if j not in self.out and self.cl.sim.t - self.served.get(j, -1e9) >= self.cl.rtx:
                self.serve(j, pin=False)
            return
        sponsor = min(self.members())
        if sponsor != self.i:
            self.send(sponsor, "hello", addr, len(addr) + 8)
        # busy with another change this epoch, or a member is silent (evictions first: admitting
        # needs every member's vote): the newcomer asks again
        elif self.my_vote is None and not self.defer and not self.others_voted() and not self.silent(QUIET):
            self.vote(self.out, [addr])

    def is_void(self, ev):
        return any(lo < ev.seq and (hi is None or ev.seq < hi) for lo, hi, _ in self.void.get(ev.author, []))

    def gone(self, author, seq):
        """Void for good: its author has voted back in since, replacing its own events with a
        snapshot's, so the event and its ancestors may exist nowhere."""
        return any(lo < seq and hi is not None and seq < hi for lo, hi, _ in self.void.get(author, []))

    def settled(self, eid, ref):
        """ref = [author, seq, height] of event eid: gone, or folded here (or folded past, as a
        no-op). Nothing it names is still to apply."""
        a, s, _ = ref
        return self.gone(a, s) or s <= self.fseq.get(a, 0)

    def has(self, eid, ref):
        return eid in self.store or ref is not None and self.settled(eid, ref)

    def missing(self, ev):
        refs = ev.refs if len(ev.refs) == len(ev.parents) else [None] * len(ev.parents)
        return [p for p, r in zip(ev.parents, refs) if not self.has(p, r)]

    def unwait(self, ev):
        """ev no longer waits for parents: stop fetching those nothing else waits for."""
        for p in ev.parents:
            w = self.waiting.get(p)
            if w and ev.id in w:
                w.remove(ev.id)
                if not w:
                    del self.waiting[p]
                    self.requested.pop(p, None)  # its fetch timer finds it gone and stops

    def serve(self, j, pin=True):
        """Send a peer this node's state to start from. An evicted peer's events are held until it
        is back (pin); a new member's are held anyway, since stability waits for every member."""
        self.served[j] = self.cl.sim.t
        if pin:
            self.pinned.add(j)
        self.cl.stats["snapshots"] += 1
        snap = dict(epoch=self.epoch, out=sorted(self.out), peers=list(self.peers),
                    void={a: [list(g) for g in gs] for a, gs in self.void.items()},
                    base=self.ledger.base.snapshot(), folded=self.ledger.folded, fseq=dict(self.fseq),
                    store=list(self.store.values()),
                    count=self.count, tips=dict(self.tips), max_h=self.max_h, top=list(self.top))
        size = sum(e.size() for e in snap["store"]) + self.ledger.base.wire_size() + 8
        self.send(j, "snapshot", snap, size)

    def on_snapshot(self, snap):
        """Joining: start from a member's state. Evicted: replace local state with a member's, then
        vote this node back in at its next advert (a daemon saves the snapshot first: once members
        count it back in, they will not send it another)."""
        if self.i is None:
            if self.addr in snap["peers"]:
                self.i = snap["peers"].index(self.addr)
                self.install(snap)
            return
        if (self.i not in snap["out"] or snap["epoch"] < self.epoch
                or self.i in self.out and (self.my_vote is not None or self.reask)):  # asking already
            return
        self.install(snap)
        if self.my_vote is None:  # else the snapshot holds this node's vote for its epoch already
            self.reask = True

    def install(self, snap):
        """Take a member's state. Events this node held that the snapshot lacks are offered again
        afterwards: it may have advertised them already, and peers may have folded them since. That
        includes its own votes (peers count them, and its next event must descend from them), but
        not its own writes: those are past its cut, void, and gone once it is back."""
        self.cl.stats["installs"] += 1
        held = sorted([*self.store.values(), *self.pending.values()], key=lambda e: (e.height, e.author, e.id))
        self.peers, self.n = list(snap["peers"]), len(snap["peers"])
        self.epoch, self.out = snap["epoch"], set(snap["out"])
        self.void = {a: [list(g) for g in gs] for a, gs in snap["void"].items()}
        mine = self.ledger.folded > snap["folded"]  # this node has folded further: keep its checkpoint
        if mine:
            self.cl.stats["kept_checkpoint"] += 1
        else:
            self.ledger.base.restore(snap["base"])
            self.ledger.folded, self.fseq = snap["folded"], dict(snap["fseq"])
        self.ledger.live, self.store, self.votes = {}, {}, {}
        for ev in snap["store"]:
            if ev.payload.get("op") == "evict":
                self.votes.setdefault(ev.payload["epoch"], {})[ev.author] = ev
            if mine and (ev.height, ev.author, ev.id) <= self.ledger.folded:
                continue  # in the checkpoint already, or a voided no-op
            self.store[ev.id] = ev
            self.ledger.add(ev)
            if self.is_void(ev):
                self.ledger.void(ev.id)
        self.tips, self.count = dict(snap["tips"]), snap["count"]
        self.max_h, self.top = snap["max_h"], list(snap["top"])
        self.pending, self.waiting, self.requested = {}, defaultdict(list), {}
        self.known = [set() for _ in range(self.n)]
        own = self.votes.get(self.epoch, {}).get(self.i)
        self.my_vote, self.pinned, self.heard = own and change(own), set(), [self.cl.sim.t] * self.n
        self.defer, self.reask, self.outed = 0, False, {j: self.cl.sim.t for j in self.out}
        for ev in held:
            if ((ev.author != self.i or ev.payload.get("op") == "evict") and ev.id not in self.store and ev.id not in self.pending
                    and not self.settled(ev.id, ev.ref())):
                self.cl.stats["kept_events"] += 1
                missing = self.missing(ev)
                if missing:
                    self.pending[ev.id] = ev
                    for p in missing:
                        self.waiting[p].append(ev.id)
                else:
                    self.deliver(ev)

    # --- receiving
    def on_msg(self, src, kind, m):
        """src: the sender's id as it knows it, None if it has none yet. One this node hasn't
        admitted yet (an id past self.n) is treated like a stranger: only hello is accepted."""
        if self.i is None:  # joining: wait for the snapshot
            if kind == "snapshot":
                self.on_snapshot(m)
            return
        if src is None or src >= self.n or not self.peers[src]:  # a stranger, or retired
            if kind == "hello":
                self.on_hello(m)
            return
        self.heard[src] = self.cl.sim.t
        if (src in self.out and src not in self.votes.get(self.epoch, {})
                and self.cl.sim.t - self.served.get(src, -1e9) >= self.cl.rtx):
            self.serve(src)  # evicted and not yet asking back in
        if kind in ("event", "fetch_reply"):
            self.on_event(m, src, kind)
        elif kind == "frontier":
            self.on_frontier(m, src)
        elif kind == "fetch":
            self.on_fetch(m, src)
        elif kind == "sync":
            self.on_sync(m, src)
        elif kind == "sync_reply":
            for ev in m:
                self.on_event(ev, src, kind)
        elif kind == "snapshot":
            self.on_snapshot(m)
        elif kind == "hello":
            self.on_hello(m)

    def on_event(self, ev, src, kind):
        if ev.id in self.store or ev.id in self.pending:
            self.cl.stats["dup_" + kind] += 1
            return
        if ev.id in self.requested:
            self.cl.stats["attempts"].append(self.requested.pop(ev.id))
        if self.settled(ev.id, ev.ref()):  # folded here already, or a no-op; references to it are settled
            self.cl.stats["dup_settled"] += 1
            return
        missing = self.missing(ev)
        if not missing:
            self.deliver(ev)
            return
        self.pending[ev.id] = ev
        for p in missing:
            self.waiting[p].append(ev.id)
            self.want(p, src)

    def want(self, pid, src):
        if pid in self.store or pid in self.pending or pid in self.requested:
            return
        self.requested[pid] = 0
        self.cl.sim.at(self.cl.fetch_after, lambda: self.fetch(pid, src))

    def fetch(self, pid, target):
        if pid not in self.requested:
            return  # arrived meanwhile
        self.requested[pid] += 1
        self.cl.stats["fetch_requests"] += 1
        self.send(target, "fetch", pid, HASH + 8)
        nxt = (target + 1) % self.n
        if nxt == self.i:
            nxt = (nxt + 1) % self.n
        self.cl.sim.at(self.cl.rtx, lambda: self.fetch(pid, nxt))

    def on_fetch(self, pid, src):
        ev = self.store.get(pid)
        if ev is not None:
            self.send(src, "fetch_reply", ev, ev.size())
        else:
            self.cl.stats["fetch_miss"] += 1

    def on_frontier(self, tips, src):
        """tips: [id, author, seq, height] each."""
        if not all(self.has(t, r) for t, *r in tips):
            self.cl.sim.at(self.cl.fetch_after, lambda: self.sync(src, tips))
            return  # walk only once every advertised tip is here or settled
        known, stack = self.known[src], [t for t, *_ in tips]
        while stack:
            x = stack.pop()
            if x in known or x not in self.ledger.live:  # already known, or already stable and folded
                continue
            known.add(x)
            stack.extend(self.store[x].parents)

    def sync(self, src, tips):
        if all(self.has(t, r) for t, *r in tips) or self.cl.sim.t - self.last_sync < self.cl.rtx:
            return  # gap closed, or this node synced recently (one sync per node per window)
        self.last_sync = self.cl.sim.t
        self.cl.stats["syncs"] += 1
        mine = list(self.tips)
        self.send(src, "sync", mine, HASH * len(mine) + 8)

    def on_sync(self, tips, src):
        """Reply with every stored event outside the closure of the requester's tips, by height."""
        have, stack = set(), [t for t in tips if t in self.store]
        while stack:
            x = stack.pop()
            if x in have:
                continue
            have.add(x)
            ev = self.store.get(x)
            if ev is not None:
                stack.extend(ev.parents)
        batch = sorted((e for e in self.store.values() if e.id not in have), key=lambda e: e.height)
        self.cl.stats["sync_events"] += len(batch)
        if batch:
            self.send(src, "sync_reply", batch, sum(e.size() for e in batch))

    def deliver(self, ev):
        work = [ev]
        while work:
            ev = work.pop()
            if ev.author >= self.n:  # a newcomer's: the votes admitting it are ancestors, delivered
                self.tally()         # in this batch but not yet tallied
            self.count += 1
            self.store[ev.id] = ev
            for p in ev.parents:
                self.tips.pop(p, None)
            self.tips[ev.id] = ev.ref()
            self.max_h = max(self.max_h, ev.height)
            self.top[ev.author] = max(self.top[ev.author], ev.seq)
            self.ledger.add(ev)
            if ev.payload.get("op") == "evict":
                self.votes.setdefault(ev.payload["epoch"], {})[ev.author] = ev
                if ev.author == self.i and ev.payload["epoch"] == self.epoch:
                    self.my_vote = change(ev)  # also when replayed: a restarted node never votes twice
                for g in self.void.get(ev.author, []):  # its first vote after eviction: back in
                    if g[1] is None and ev.payload["epoch"] > g[2]:
                        g[1] = ev.seq
            if self.is_void(ev):
                self.ledger.void(ev.id)
            self.cl.hook(self.i, ev)
            for c in self.waiting.pop(ev.id, []):
                child = self.pending.get(c)
                if child is not None and not self.missing(child):
                    self.unwait(child)
                    work.append(self.pending.pop(c))
        self.tally()

    # --- housekeeping
    def stable(self, eid, out):
        """Every member other than the evicted ones (`out`) holds eid."""
        return is_stable(eid, self.known, self.i, out)

    def compact(self):
        """Fold the longest stable canonical prefix; folded events leave the store, and so do gone
        ones on the way. Then settle pending events: drop the settled ones, and deliver those whose
        missing parents have become settled."""
        if self.i is None:
            return
        out = (self.out if self.my_vote is None else self.out & self.my_vote[0]) - self.pinned
        pending = [dict(v.payload["out"]) for v in self.votes.get(self.epoch, {}).values()]
        passed = []  # gone entries skipped on the way: they leave once every member knows they are gone
        for ent in sorted(self.ledger.live.values()):
            eid = ent[2]
            ev = self.store[eid]
            if self.gone(ev.author, ev.seq):
                passed.append(eid)
                continue
            # a pending vote that hasn't seen ev may still make it void
            if not self.stable(eid, out) or any(ev.seq > p.get(ev.author, ev.seq) for p in pending):
                break
            self.ledger.fold(eid)
            self.fseq[ev.author] = max(self.fseq.get(ev.author, 0), ev.seq)  # each of an author's events descends from the last
            self.cl.stats["fold_lag_h"].append(self.max_h - ent[0])  # how far behind the frontier
            for k in self.known:
                k.discard(eid)
            del self.store[eid]
        votes = [e for e in self.store.values() if e.payload.get("op") == "evict"]
        back = {(e.author, e.seq) for e in votes}
        retiring = {j for e in votes for j in e.payload.get("retire", ())}
        for eid in passed:
            ev = self.store[eid]
            hi = next(h for lo, h, _ in self.void[ev.author] if h is not None and lo < ev.seq < h)
            # the vote that brought its author back (or retired it) is folded: every member holds it
            if (ev.author not in retiring) if hi == RETIRED else ((ev.author, hi) not in back):
                self.ledger.drop(eid)
                for k in self.known:
                    k.discard(eid)
                del self.store[eid]
        for eid in sorted(self.pending):
            ev = self.pending[eid]
            if self.settled(eid, ev.ref()):
                del self.pending[eid]
                self.unwait(ev)
                self.cl.stats["dropped_settled"] += 1
        for eid in sorted(self.pending):
            ev = self.pending.get(eid)
            if ev is not None and not self.missing(ev):
                del self.pending[eid]
                self.unwait(ev)
                self.deliver(ev)

    def state(self):
        """The tentative state: the checkpoint plus every unstable operation, in canonical order."""
        return self.ledger.state()

    balances = state  # the bank ledger's name for it (the benchmarks call every system's balances())

    def footprint(self):
        return dict(store=len(self.store), pending=len(self.pending), ledger=len(self.ledger.live),
                    known=sum(map(len, self.known)))
