"""Landauer-bounded dynamic cutoff  dsigma_max^thermo(t)."""
from __future__ import annotations

import math
from dataclasses import dataclass

KB = 1.380649e-23  # J/K


@dataclass(frozen=True)
class ThermoParams:
    t_ref: float = 300.0          # K, full headroom at/below this
    t_max: float = 400.0          # K, zero headroom at/above this (junction limit)
    hold_w_per_bit: float = 1e-6  # W to keep one bit live (calibration knob)
    dt: float = 1e-3              # s per logical step (converts erase J -> W)
    cap: int = 10_000             # cutoff ceiling when thermally unconstrained


def erase_work(T: float, bits: float) -> float:
    """Q_erase = k_B T ln2 * H  (Joules)."""
    return KB * T * math.log(2) * bits


def headroom(T: float, qdot: float, p_avail: float, p: ThermoParams = ThermoParams()) -> float:
    """Watts we can spend on memory: min(dissipation, supply), derated linearly with T."""
    derate = min(1.0, max(0.0, (p.t_max - T) / (p.t_max - p.t_ref)))
    return max(0.0, min(qdot, p_avail)) * derate


def delta_sigma_max(T: float, qdot: float, p_avail: float, rho: float, h_bits: float,
                    p: ThermoParams = ThermoParams()) -> int:
    """Largest logical age we can afford to hold.

    Live bits ~ rho * h_bits * dsigma (events per step * bits per event * steps), so
    hold power = hold_w_per_bit * rho * h_bits * dsigma, plus steady erasure power
    rho * Q_erase(h_bits) / dt. Solve budget = headroom - erasure for dsigma; floor 1.
    A density spike (rho >> 0) shrinks the cutoff in proportion.
    """
    budget = headroom(T, qdot, p_avail, p) - rho * erase_work(T, h_bits) / p.dt
    per_age = p.hold_w_per_bit * rho * h_bits
    if per_age <= 0:
        return p.cap
    return int(min(p.cap, max(1, budget // per_age))) if budget > 0 else 1
