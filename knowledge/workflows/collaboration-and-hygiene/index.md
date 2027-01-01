<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Collaboration And Hygiene
- [Stigmergy Coordination, Knowledge Curation, and Long-Run Context Rotation](stigmergy-coordination-knowledge-curation-and-context-rotation.md): Coordinating multi-agent teams primarily through shared disk artifacts plus 1-to-1 peer messages, isolating knowledge writes under one sole writer (`knowledge-1`), and rotating long-lived seats via dual-track compaction watermarks (`Explorer` on `REFLECT` at `>= 3` compactions; other stateful roles at `4` compactions rebounding to `>= 55%` or forced at `>= 5`) preserve KV-cache hit rates and prevent multi-hour context decay.
