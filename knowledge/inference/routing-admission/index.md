<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Routing Admission
- [Predicted-TTFT Cache-Queue Routing and Deadline Admission Prevent Prefix Thrashing and Overload Collapse](cache-queue-aware-routing-and-deadline-admission.md): Routing requests across LLM replicas by predicted Time-to-First-Token (combining uncached prefix tokens with synchronously tracked in-flight queue load) preserves prefix-cache locality without hot-replica flash crowds, while early deadline-based rejection protects SLO goodput under sustained overload.
