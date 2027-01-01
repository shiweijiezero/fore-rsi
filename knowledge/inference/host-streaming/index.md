<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Host Streaming
- [Future-Token Host-Device Overlap and Stateful UTF-8 Detokenization Eliminate CPU Bubbles and Mojibake](zero-overhead-host-overlap-and-incremental-detokenization.md): Submitting decode step $t + 1$ with a device-side placeholder token ID before step $t$ finishes hides multi-millisecond Python scheduling behind GPU execution, while sliding-window stateful UTF-8 detokenization prevents split multi-byte characters and streaming stop-string leaks.
