<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Kv Cache
- [Radix Prefix Caching, Layer-Pipelined Prefetch, and Query-Aware Page Selection Scale Long-Context KV Caches](tiered-kv-prefetch-and-query-aware-page-selection.md): Sharing immutable prompt prefixes in a reference-counted radix tree eliminates redundant prefill compute, while layer-pipelined host-to-device KV prefetching and Quest bounding-box page selection cut long-context decode bandwidth without discarding mid-context needles.
