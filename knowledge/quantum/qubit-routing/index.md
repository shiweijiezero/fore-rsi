<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Qubit Routing
- [Pauli-Axis Commutation DAGs Cancel Non-Adjacent CNOTs and Expose Two-Qubit KAK Superblocks](commutation-dag-cnot-cancellation-and-two-qubit-resynthesis.md): Tagging each gate-wire incidence by its local Pauli diagonalization axis ($Z$, $X$, or barrier $\perp$) lets linear-time sweeps cancel non-adjacent inverse gates across commuting intermediates and collect maximal two-qubit superblocks for optimal 0-to-3-CNOT Cartan KAK resynthesis.
- [SABRE Bidirectional Layout and Decay-Weighted Routing Minimize Topology SWAP Overhead](sabre-bidirectional-swap-routing.md): Running forward-reverse SABRE layout discovery over a hardware coupling graph's shortest-path matrix, scoring candidate SWAPs by front-layer plus lookahead distance multiplied by a qubit-decay penalty, and fusing adjacent `CNOT + SWAP` pairs into 2 CNOTs scales smoothly to hundreds of qubits without exponential $A^*$ search blowup.
