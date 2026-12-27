# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Temporary-AND MBUC statevector model, bipolar controlled add/subtract, and spooky-pebble DP."""

from __future__ import annotations

from dataclasses import dataclass
from functools import cache

import numpy as np

__all__ = [
    "BipolarQuadraticScanResult",
    "evaluate_bipolar_quadratic_without_squaring",
    "simulate_in_place_sum_wrong_x_meas",
    "simulate_temporary_and_mbuc_branches",
    "spacetime_wire_retention_worthwhile",
    "spooky_pebble_carry_toffolis",
    "target_conjugated_ctrl_add_sub",
]


@dataclass(frozen=True, slots=True)
class BipolarQuadraticScanResult:
    """Result and Toffoli count of squaring-free nested bipolar degree-2 evaluation."""

    value: int
    toffolis: int


def simulate_temporary_and_mbuc_branches(
    amps_4: np.ndarray,
) -> tuple[np.ndarray, np.ndarray]:
    """Simulate |x, y, 0> -> |x, y, x & y> followed by H, Z-measure m in {0,1}, and cond-CZ.

    Returns `(post_m0_state_4, post_m1_state_4)` normalized over `(x, y)` basis states.
    """
    psi = np.asarray(amps_4, dtype=np.complex128)
    if psi.shape != (4,):
        raise ValueError(f"Expected 4-amplitude 2-qubit input state, got {psi.shape}.")

    # Forward temporary AND into 3rd qubit: basis index (x<<2) | (y<<1) | (x & y).
    state_8 = np.zeros(8, dtype=np.complex128)
    for x in (0, 1):
        for y in (0, 1):
            xy_idx = (x << 1) | y
            and_bit = x & y
            state_8[(xy_idx << 1) | and_bit] = psi[xy_idx]

    # Apply Hadamard on the 3rd (AND) qubit.
    inv_sqrt2 = 1.0 / np.sqrt(2.0)
    post_h = np.zeros(8, dtype=np.complex128)
    for xy_idx in range(4):
        a0 = state_8[(xy_idx << 1) | 0]
        a1 = state_8[(xy_idx << 1) | 1]
        post_h[(xy_idx << 1) | 0] = inv_sqrt2 * (a0 + a1)
        post_h[(xy_idx << 1) | 1] = inv_sqrt2 * (a0 - a1)

    # Branch m = 0 (no CZ needed) and branch m = 1 (apply classically conditioned CZ(x, y)).
    branch_m0 = np.sqrt(2.0) * post_h[0::2]
    branch_m1 = np.sqrt(2.0) * post_h[1::2].copy()
    branch_m1[0b11] *= -1.0  # CZ flips |11> phase
    return branch_m0, branch_m1


def simulate_in_place_sum_wrong_x_meas(amps_4: np.ndarray) -> np.ndarray:
    """Counterexample: measuring an overwritten in-place 1-bit sum |x, x ^ y> in X basis fails."""
    psi = np.asarray(amps_4, dtype=np.complex128)
    in_place = np.array([psi[0], psi[1], psi[3], psi[2]], dtype=np.complex128)
    # Apply H on 2nd qubit and project m = 0 -> collapses superposition over y!
    branch0 = np.array(
        [in_place[0] + in_place[1], in_place[2] + in_place[3]],
        dtype=np.complex128,
    )
    norm = float(np.linalg.norm(branch0))
    return branch0 / max(norm, 1e-15)


def target_conjugated_ctrl_add_sub(
    ctrl_subtract: int,
    operand_a: int,
    target_b: int,
    width: int,
) -> tuple[int, int]:
    """Execute |s, a, b> -> |s, a, (b +/- a) mod 2^width> in (width - 1) Toffolis."""
    mask = (1 << width) - 1
    b_conj = (target_b ^ mask) if ctrl_subtract else (target_b & mask)
    summed = (b_conj + (operand_a & mask)) & mask
    b_out = (summed ^ mask) if ctrl_subtract else summed
    return b_out, max(0, width - 1)


def evaluate_bipolar_quadratic_without_squaring(
    t_val: int,
    num_bits: int,
    *,
    c0: int,
    c1: int,
    c2: int,
    acc_width: int = 24,
) -> BipolarQuadraticScanResult:
    """Evaluate c0 + c1 * tau + c2 * tau^2 where tau = 2*t - (2^m - 1) using zero squaring gates.

    Uses identity tau^2 = sum_i 4^i + 2 * sum_{j > i} sigma_j * sigma_i * 2^{i+j} with
    sigma_i = 2*t_i - 1 in {-1, +1}, executed via nested (w - 1)-Toffoli bipolar add-subtracts.
    """
    diag_const = sum(1 << (2 * i) for i in range(num_bits))
    acc = (c0 + c2 * diag_const) & ((1 << acc_width) - 1)
    toffolis = 0

    for j in range(num_bits):
        bit_j = (t_val >> j) & 1
        ctrl_sub_j = 1 - bit_j  # bit=1 -> +1 (ctrl_sub=0), bit=0 -> -1 (ctrl_sub=1)
        # Inner linear combination: c1 * 2^j + c2 * 2 * 2^j * sum_{i < j} sigma_i * 2^i
        inner = c1 << j
        for i in range(j):
            bit_i = (t_val >> i) & 1
            ctrl_sub_i = 1 - bit_i
            term = c2 << (i + j + 1)
            inner, dt = target_conjugated_ctrl_add_sub(ctrl_sub_i, term, inner, acc_width)
            toffolis += dt
        acc, dt_outer = target_conjugated_ctrl_add_sub(ctrl_sub_j, inner, acc, acc_width)
        toffolis += dt_outer

    # Interpret signed two's-complement result
    if acc & (1 << (acc_width - 1)):
        acc -= 1 << acc_width
    return BipolarQuadraticScanResult(value=acc, toffolis=toffolis)


@cache
def spooky_pebble_carry_toffolis(num_carries: int, pebbles: int) -> int:
    """Exact minimum temporary-AND count to compute and unghost `num_carries` with `pebbles`."""
    if num_carries <= 1:
        return 0
    if pebbles <= 0:
        raise ValueError("At least 1 pebble is required.")
    if pebbles == 1:
        return 2 * (num_carries - 1)
    if pebbles >= num_carries:
        return num_carries - 1
    return min(
        split
        + spooky_pebble_carry_toffolis(num_carries - split, pebbles - 1)
        + spooky_pebble_carry_toffolis(split, pebbles)
        for split in range(1, num_carries)
    )


def spacetime_wire_retention_worthwhile(
    *,
    current_qubits: int,
    extra_qubits: int,
    current_gates: float,
    saved_gates: float,
    width_exponent: float = 1.0,
) -> bool:
    """Return True if retaining `extra_qubits` to save `saved_gates` lowers Q^alpha * C_gate."""
    old_cost = (current_qubits**width_exponent) * current_gates
    new_cost = ((current_qubits + extra_qubits) ** width_exponent) * (current_gates - saved_gates)
    return new_cost < old_cost
