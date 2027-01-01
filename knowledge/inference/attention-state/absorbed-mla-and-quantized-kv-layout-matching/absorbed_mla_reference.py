# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Reference tensor contractions and byte/FLOP sizing for matrix-absorbed MLA."""

from __future__ import annotations

import math
from dataclasses import dataclass

import numpy as np

__all__ = [
    "KvFootprintSummary",
    "MlaConfig",
    "absorbed_mla_attention",
    "absorbed_vs_unabsorbed_crossover",
    "kv_cache_bytes_per_token",
    "standard_mla_attention",
]


@dataclass(frozen=True, slots=True)
class MlaConfig:
    """MLA architecture dimensions (defaults match DeepSeek-V2 / DeepSeek-V3)."""

    num_heads: int = 128
    kv_lora_rank: int = 512
    qk_nope_head_dim: int = 128
    qk_rope_head_dim: int = 64
    v_head_dim: int = 128
    fp8_block_size: int = 128


@dataclass(frozen=True, slots=True)
class KvFootprintSummary:
    """Exact per-token KV cache byte footprint across MHA, BF16 MLA, and tile-FP8 MLA."""

    mha_bf16_bytes: int
    mla_bf16_bytes: int
    mla_tile_fp8_bytes: int
    bf16_reduction_ratio: float
    tile_fp8_reduction_ratio: float


def _softmax_last_axis(logits: np.ndarray) -> np.ndarray:
    shifted = logits - np.max(logits, axis=-1, keepdims=True)
    exp_vals = np.exp(shifted)
    return exp_vals / np.sum(exp_vals, axis=-1, keepdims=True)


def standard_mla_attention(
    q_nope: np.ndarray,
    q_rope: np.ndarray,
    c_kv: np.ndarray,
    k_rope: np.ndarray,
    w_uk: np.ndarray,
    w_uv: np.ndarray,
) -> np.ndarray:
    """Unabsorbed MLA attention that materializes per-head K and V before attention.

    Shapes:
      q_nope: [s_q, H, d_nope]
      q_rope: [s_q, H, d_r]
      c_kv:   [L_ctx, d_c]
      k_rope: [L_ctx, d_r]
      w_uk:   [H, d_nope, d_c]
      w_uv:   [H, d_v, d_c]
    Returns:
      output: [s_q, H, d_v]
    """
    d_nope = q_nope.shape[-1]
    d_r = q_rope.shape[-1]
    scale = 1.0 / math.sqrt(d_nope + d_r)

    # Materialize per-head K [L_ctx, H, d_nope] and V [L_ctx, H, d_v]
    k_nope = np.einsum("lc,hdc->lhd", c_kv, w_uk, optimize=True)
    v_full = np.einsum("lc,hvc->lhv", c_kv, w_uv, optimize=True)

    scores_nope = np.einsum("qhd,lhd->hql", q_nope, k_nope, optimize=True)
    scores_rope = np.einsum("qhr,lr->hql", q_rope, k_rope, optimize=True)
    probs = _softmax_last_axis((scores_nope + scores_rope) * scale)
    return np.einsum("hql,lhv->qhv", probs, v_full, optimize=True)


def absorbed_mla_attention(
    q_nope: np.ndarray,
    q_rope: np.ndarray,
    c_kv: np.ndarray,
    k_rope: np.ndarray,
    w_uk: np.ndarray,
    w_uv: np.ndarray,
) -> np.ndarray:
    """Matrix-absorbed MLA turning H-head MHA into H:1 MQA over shared latent cache c_kv.

    Shapes match `standard_mla_attention`. Returns exact equivalent output [s_q, H, d_v]
    without ever materializing per-head K or V tensors across context length L_ctx.
    """
    d_nope = q_nope.shape[-1]
    d_r = q_rope.shape[-1]
    scale = 1.0 / math.sqrt(d_nope + d_r)

    # Absorb W_UK into queries: q_abs [s_q, H, d_c]
    q_abs = np.einsum("qhd,hdc->qhc", q_nope, w_uk, optimize=True)

    # Attend directly against the single shared latent entry [L_ctx, d_c] and [L_ctx, d_r]
    scores_latent = np.einsum("qhc,lc->hql", q_abs, c_kv, optimize=True)
    scores_rope = np.einsum("qhr,lr->hql", q_rope, k_rope, optimize=True)
    probs = _softmax_last_axis((scores_latent + scores_rope) * scale)

    # Weighted sum in latent space [s_q, H, d_c], then expand once through W_UV -> [s_q, H, d_v]
    latent_out = np.einsum("hql,lc->qhc", probs, c_kv, optimize=True)
    return np.einsum("qhc,hvc->qhv", latent_out, w_uv, optimize=True)


_DEFAULT_MLA_CONFIG = MlaConfig()


def kv_cache_bytes_per_token(config: MlaConfig = _DEFAULT_MLA_CONFIG) -> KvFootprintSummary:
    """Compute exact per-token KV cache bytes for standard MHA, BF16 MLA, and tile-FP8 MLA."""
    # Standard H-head BF16 MHA stores K (d_nope) + V (d_v) per head (2 bytes/element).
    mha_bf16 = 2 * config.num_heads * (config.qk_nope_head_dim + config.v_head_dim)
    # BF16 MLA stores one shared (d_c + d_r) vector at 2 bytes/element.
    mla_bf16 = 2 * (config.kv_lora_rank + config.qk_rope_head_dim)
    # FlashMLA tile-FP8 stores d_c FP8 latent bytes + FP32 per-block scales + BF16 RoPE keys.
    num_scale_blocks = math.ceil(config.kv_lora_rank / config.fp8_block_size)
    mla_tile_fp8 = config.kv_lora_rank + 4 * num_scale_blocks + 2 * config.qk_rope_head_dim
    return KvFootprintSummary(
        mha_bf16_bytes=mha_bf16,
        mla_bf16_bytes=mla_bf16,
        mla_tile_fp8_bytes=mla_tile_fp8,
        bf16_reduction_ratio=1.0 - (mla_bf16 / mha_bf16),
        tile_fp8_reduction_ratio=1.0 - (mla_tile_fp8 / mha_bf16),
    )


def absorbed_vs_unabsorbed_crossover(
    config: MlaConfig = _DEFAULT_MLA_CONFIG,
    ctx_len: int | None = None,
) -> float:
    """Compute exact query-token crossover s_q* where absorbed and unabsorbed MLA FLOPs match."""
    dc = config.kv_lora_rank
    dn_plus_dv = config.qk_nope_head_dim + config.v_head_dim
    denom_asym = 2 * dc - dn_plus_dv
    if denom_asym <= 0:
        raise ValueError("Asymptotic crossover requires 2 * kv_lora_rank > d_nope + d_v.")
    num = dc * dn_plus_dv
    if ctx_len is None:
        return num / denom_asym
    if ctx_len <= 0:
        raise ValueError("`ctx_len` must be a positive integer.")
    return num / (denom_asym + num / ctx_len)
