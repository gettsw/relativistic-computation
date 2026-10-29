"""Discrete-event simulation loop and telemetry."""
from __future__ import annotations

import csv
import random

from ..agents.base import RFSAAgent
from ..agents.router import Router
from .network import Network


class Runner:
    """policy(agent, step, rng) -> payload dict | None;  thermal(agent, step) -> (T, qdot, p_avail)."""

    def __init__(self, agents: list[RFSAAgent], network: Network, policy, thermal=None, seed: int = 0):
        self.agents, self.policy, self.thermal = agents, policy, thermal
        self.router = Router(agents, network)
        self.rng = random.Random(seed)
        self.now, self.step, self.log = 0.0, 0, []

    def tick(self, dt: float = 1.0) -> None:
        self.now += dt
        self.step += 1
        for a in self.agents:
            payload = self.policy(a, self.step, self.rng)
            if payload is not None:
                self.router.broadcast(a.id, a.emit(payload), self.now)
        self.router.deliver_until(self.now)
        for a in self.agents:
            T = None
            if self.thermal:
                T, qdot, p_avail = self.thermal(a, self.step)
                a.thermal_update(T, qdot, p_avail)
            self.log.append(dict(step=self.step, agent=a.id, events=len(a.poset),
                                 pending=len(a.pending), width=len(a.poset.frontier()),
                                 dmax=a.dmax, dark=a.poset.dark, tick=int(a.clock[a.id]), T=T))

    def run(self, steps: int) -> list[dict]:
        for _ in range(steps):
            self.tick()
        return self.log

    def drain(self) -> None:
        """Deliver everything still in flight."""
        self.router.deliver_until()

    def write_csv(self, path: str) -> None:
        with open(path, "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(self.log[0]))
            w.writeheader()
            w.writerows(self.log)


if __name__ == "__main__":  # demo: 4 agents, commutative counter, thermal spike at steps 40-60
    def add(q, evs):
        return q + sum(e.payload["v"] for e in evs), []

    agents = [RFSAAgent(i, 4, add, 0) for i in range(4)]
    spike = lambda a, s: (420.0, 1e-3, 1e-3) if 40 <= s < 60 else (300.0, 5.0, 5.0)
    r = Runner(agents, Network(0.5, 2.0), lambda a, s, rng: {"v": 1} if rng.random() < 0.5 else None, spike)
    r.run(80)
    r.drain()
    for row in r.log[::40]:
        print(row)
    print("states:", [a.q for a in agents])
