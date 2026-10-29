"""Salted Bloom filter over event ids, sized for a target false-positive rate.

A fresh salt per sync request means a false positive hides a different set of events each time,
so an event wrongly filtered once is shipped by the next sync instead of being lost for good.
"""
from __future__ import annotations

import hashlib
import math


class Bloom:
    def __init__(self, items, fp=0.01, salt=0):
        n = max(1, len(items))
        self.m = max(8, math.ceil(-n * math.log(fp) / math.log(2) ** 2))
        self.k = max(1, round(self.m / n * math.log(2)))
        self.salt, self.bits = salt, 0
        for x in items:
            for i in self._idx(x):
                self.bits |= 1 << i

    def _idx(self, x):
        h = hashlib.blake2b(f"{self.salt}:{x}".encode(), digest_size=16).digest()
        a, b = int.from_bytes(h[:8], "big"), int.from_bytes(h[8:], "big") | 1
        return [(a + i * b) % self.m for i in range(self.k)]

    def __contains__(self, x):
        return all(self.bits >> i & 1 for i in self._idx(x))

    @property
    def nbytes(self):
        return math.ceil(self.m / 8)


if __name__ == "__main__":
    b = Bloom([f"e{i}" for i in range(1000)], salt=7)
    assert all(f"e{i}" in b for i in range(1000))                    # no false negatives
    fp = sum(f"x{i}" in b for i in range(20000)) / 20000
    assert fp < 0.02, fp
    print(f"1000 items -> {b.nbytes} B, k={b.k}, measured false-positive rate {fp:.3%}")
