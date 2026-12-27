# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Sub-second falsification probe for `select_swap_qroam.py`."""

from __future__ import annotations

import time

import numpy as np
from select_swap_qroam import (
    dirty_select_swap_toffolis,
    non_separable_coset_rank,
    optimal_clean_qroam_toffolis,
    quadratic_pool_can_span_table,
    simulate_joint_multi_table_mbuc_unlookup,
)


def run_falsification_probe() -> None:
    """Verify SelectSwap QROAM scaling, joint multi-table MBUC, dirty inversion, and rank bounds."""
    started = time.perf_counter()
    rng = np.random.default_rng(2718)

    # 1. Sublinear clean QROAM + width-independent MBUC unlookup on L=1024, b=32.
    lam, fwd_t, un_t = optimal_clean_qroam_toffolis(1024, 32)
    assert lam == 4
    assert fwd_t == 351 < 1023
    assert un_t == 62 < 1023

    # 2. Joint single-pass MBUC unlookup across K=3 16-bit tables over L=64 addresses.
    num_entries = 64
    tables = [rng.integers(0, 1 << 16, size=num_entries, dtype=np.int64) for _ in range(3)]
    raw = rng.normal(size=num_entries) + 1.0j * rng.normal(size=num_entries)
    psi_addr = raw / np.linalg.norm(raw)
    for _ in range(15):
        masks = [int(rng.integers(0, 1 << 16)) for _ in range(3)]
        restored, joint_un_t = simulate_joint_multi_table_mbuc_unlookup(psi_addr, tables, masks)
        assert np.allclose(restored, psi_addr, atol=1e-13)
        assert joint_un_t == 14  # 2*sqrt(64) - 2 = 14 Toffolis for all 48 output bits combined!

    # 3. Dirty-ancilla SelectSwap gain at L=1024, b=8 vs inversion counterexample at L=64, b=16.
    assert dirty_select_swap_toffolis(1024, 8, block_lambda=8) < 1023
    assert dirty_select_swap_toffolis(64, 16, block_lambda=2) > dirty_select_swap_toffolis(
        64, 16, block_lambda=1
    )

    # 4. Separable-coset f(h) ^ g(l) rank reduction (35 bits with 12 separable cols -> O_k <= 23).
    n_hi, n_lo = 32, 16
    f_hi = rng.integers(0, 1 << 12, size=(n_hi, 1), dtype=np.int64)
    g_lo = rng.integers(0, 1 << 12, size=(1, n_lo), dtype=np.int64)
    sep_part = (f_hi ^ g_lo).reshape(-1)  # 12 purely separable bit columns
    non_sep_part = rng.integers(0, 1 << 23, size=n_hi * n_lo, dtype=np.int64) << 12
    mixed_words = sep_part | non_sep_part
    o_k = non_separable_coset_rank(mixed_words, word_bits=35, lo_bits=4)
    assert o_k == 23 < 35

    # 5. Quadratic degree-2 F_2 pool rank deficit on 256-row (8-bit) tables when d <= 21.
    assert not quadratic_pool_can_span_table(pool_wires=20, address_bits=8)
    assert quadratic_pool_can_span_table(pool_wires=16, address_bits=7)
    assert quadratic_pool_can_span_table(pool_wires=23, address_bits=8)

    elapsed_ms = (time.perf_counter() - started) * 1000.0
    assert elapsed_ms < 1000.0
    print(
        f"SelectSwap QROAM, joint MBUC & coset-rank probe passed in {elapsed_ms:.1f} ms "
        f"(L=1024,b=32: 2046 -> {fwd_t + un_t} T; 3x16b L=64 joint unlookup={joint_un_t} T; O_k={o_k}/35)"
    )


if __name__ == "__main__":
    run_falsification_probe()
