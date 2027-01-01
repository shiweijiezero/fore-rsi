<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Attention State
- [Matrix-Absorbed Multi-Head Latent Attention Cuts Decode Bandwidth Without Hurting Prefill](absorbed-mla-and-quantized-kv-layout-matching/absorbed-mla-and-quantized-kv-layout-matching.md): Absorbing MLA up-projection weights $W_{UK}$ and $W_{UV}$ into queries and outputs turns 128-head autoregressive decode into 128:1 Multi-Query Attention over a 576-element latent KV entry (1,152 B in BF16 or 656 B in tile-FP8), while routing long fresh prefills ($s_q > s_q^\star \approx 171$ tokens at $d_c = 512, d_{\text{nope}} = d_v = 128$) to unabsorbed FlashAttention avoids 3.4x quadratic attention FLOP inflation.
