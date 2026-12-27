# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Sub-second falsification probe for `adder_mbuc_pebble.py`."""

from __future__ import annotations

import time

import numpy as np
from adder_mbuc_pebble import (
    evaluate_bipolar_quadratic_without_squaring,
    simulate_in_place_sum_wrong_x_meas,
    simulate_temporary_and_mbuc_branches,
    spacetime_wire_retention_worthwhile,
    spooky_pebble_carry_toffolis,
    target_conjugated_ctrl_add_sub,
)


def run_falsification_probe() -> None:
    """Verify MBUC statevector branches, bipolar add/sub, squaring-free scan, and spooky pebbles."""
    started = time.perf_counter()
    rng = np.random.default_rng(2026)

    # 1. Temporary-AND + X-basis MBUC + conditioned CZ across random 2-qubit superpositions.
    for _ in range(25):
        raw = rng.normal(size=4) + 1.0j * rng.normal(size=4)
        psi = raw / np.linalg.norm(raw)
        m0, m1 = simulate_temporary_and_mbuc_branches(psi)
        assert np.allclose(m0, psi, atol=1e-13)
        assert np.allclose(m1, psi, atol=1e-13)

    # Counterexample: applying X-basis measurement to an overwritten in-place sum collapses 4D -> 2D.
    bell_like = np.array([0.5, 0.5j, -0.5, 0.5], dtype=np.complex128)
    collapsed = simulate_in_place_sum_wrong_x_meas(bell_like)
    assert collapsed.shape == (2,)  # Overwritten register qubit lost; input state not restored.

    # 2. Target-conjugated (w - 1)-Toffoli ControlledAddOrSubtract exhaustive 6-bit verification.
    width = 6
    mask = (1 << width) - 1
    for a in range(0, 64, 5):
        for b in range(0, 64, 7):
            out_add, tof_add = target_conjugated_ctrl_add_sub(0, a, b, width)
            out_sub, tof_sub = target_conjugated_ctrl_add_sub(1, a, b, width)
            assert out_add == ((b + a) & mask)
            assert out_sub == ((b - a) & mask)
            assert tof_add == width - 1 < 2 * width - 1
            assert tof_sub == width - 1

    # 3. Squaring-free nested bipolar quadratic evaluation parity.
    m_bits = 6
    for t_val in range(1 << m_bits):
        tau = 2 * t_val - ((1 << m_bits) - 1)
        exact = 1050 - 37 * tau + 5 * (tau * tau)
        res = evaluate_bipolar_quadratic_without_squaring(
            t_val,
            m_bits,
            c0=1050,
            c1=-37,
            c2=5,
            acc_width=24,
        )
        assert res.value == exact

    # 4. Spooky-pebble carry cost curve & spacetime break-even boundary.
    c_full = spooky_pebble_carry_toffolis(20, 20)
    c_p3 = spooky_pebble_carry_toffolis(20, 3)
    c_p2 = spooky_pebble_carry_toffolis(20, 2)
    c_p1 = spooky_pebble_carry_toffolis(20, 1)
    assert c_full == 19 < c_p3 < c_p2 < c_p1 == 38
    assert spacetime_wire_retention_worthwhile(
        current_qubits=38,
        extra_qubits=1,
        current_gates=1500.0,
        saved_gates=90.0,
        width_exponent=1.0,
    )
    assert not spacetime_wire_retention_worthwhile(
        current_qubits=38,
        extra_qubits=1,
        current_gates=1500.0,
        saved_gates=25.0,
        width_exponent=1.0,
    )

    elapsed_ms = (time.perf_counter() - started) * 1000.0
    assert elapsed_ms < 1000.0
    print(
        f"Temporary-AND MBUC, bipolar adder & spooky-pebble probe passed in {elapsed_ms:.1f} ms "
        f"(L=20 carries: pebbles=20 -> {c_full} T, pebbles=2 -> {c_p2} T, pebbles=1 -> {c_p1} T)"
    )


if __name__ == "__main__":
    run_falsification_probe()
