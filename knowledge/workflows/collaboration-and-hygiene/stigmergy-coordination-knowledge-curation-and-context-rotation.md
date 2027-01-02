<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Stigmergy Coordination, Knowledge Curation, and Long-Run Context Rotation

TL;DR: Coordinating multi-agent teams primarily through shared disk artifacts plus 1-to-1 peer messages, isolating knowledge writes under one sole writer (`knowledge-1`), and rotating long-lived seats via dual-track compaction watermarks (`Explorer` on `REFLECT` at `>= 3` compactions; other stateful roles at `4` compactions rebounding to `>= 55%` or forced at `>= 5`) preserve KV-cache hit rates and prevent multi-hour context decay.

## Background and Motivation

Multi-agent sessions fail silently in long runs for three structural reasons: broadcast group-chat chatter floods every seat's context window with irrelevant status updates, mutating system prompts or mounted directories mid-session invalidates provider KV-caches and multiplies token cost, and letting a single conversation run through five or six lossy compactions erodes precision until the seat forgets earlier experimental constraints.

ForeRSI solves all three problems by making shared disk files the primary coordination medium (Stigmergy), keeping idle seats asleep at zero tokens, snapshotting mounted knowledge packages into immutable session roots, and rotating long-lived seats onto clean successor conversations with compact transcript pointers.

## Principles and Analysis

Three system invariants govern coordination, knowledge flow, and context lifetime.

1. Disk-first Stigmergy over broadcast chat: Shared session artifacts (`operator_intent.md`, `target_profile.md`, `reference_landmarks.json`, `explorations/exploration_map.md`, per-node `record.md`, versioned scripts and notes in `runtime/infra/`, shared profiles in `runtime/profiling/`, and hardware leases in `runtime/resources/`) carry global state on disk [1]. Execution seats read what they need on demand and restrict `send_team_message` to targeted 1-to-1 `scope="member"` exchanges (for example, deconflicting overlapping ideas, coordinating shared hardware benches with `ResourceManager`, or alerting `knowledge/knowledge-1` when primary evidence disproves a mounted card). Global budget accounting stays strictly with `Coordinator`, `Watchdog`, and `Supervisor`.
2. Five-tier knowledge resolution with sole-writer curation: Passing `--knowledge` resolves packages or `<pkg>/<category>` slices in priority order (explicit path, project `local/knowledge/`, project `knowledge/`, user `~/.config/forersi/knowledge/`, and built-in `share/forersi/knowledge/`) and snapshots them read-only into `<session>/runtime/knowledge/` alongside `manifest.json` [3]. Blind `Checker` stays unmounted. Within a session, `sidecar-knowledge-live` (`knowledge-1`) acts as the sole writer for `<session>/knowledge/`, treating every card as a conditioned hypothesis that teammates falsify and repair in place rather than authoritative dogma [3].
3. Frozen KV-cache prefixes and dual-track compaction rotation: During an active seat's lifetime, system prompts, mounted directory lists, and tool schemas remain frozen so prompt-cache prefixes stay hot across turns, while dynamic state travels in user turn messages [1]. Window rotation uses zero TTL cuts and follows a single dual-track policy in `cache_lifecycle.py` [4]: `Explorer` seats run a 3-step `EXPLORE <-> REFLECT + BLIND_CHECK` loop, never rotate mid-exploration, and open a fresh successor only when entering `REFLECT` with `compaction_events >= 3` (`EXPLORER_REFLECT_ROTATION_COMPACTIONS = 3`), whereas all other stateful roles (`Coordinator`, `ResourceManager`, `Watchdog`, `Supervisor`, `Knowledge`) stay intact below `4` compactions, rotate at a clean boundary when `compaction_events == 4` and `latest_prompt_tokens >= 55%` of `auto_compact_tokens`, and force rotation at a clean boundary at `compaction_events >= 5` so a mid-turn fifth compaction cannot deadlock handoff. On rotation, the host persists a compact `SeatHeritageBundle` with readable transcript text-view pointers (`handoffs/history.py` [2]) so the successor inherits exact provenance without dragging megabytes of stale raw tool output.

## Method and Implementation

Knowledge packages use pure Markdown trees with zero YAML frontmatter and zero OS symlinks (which break across `--ssh` mirrors and workspace reclamation). Each directory maintains a compact `index.md`, while individual cards adopt one of two layouts:

- Plain-text card: `<topic>/<slug>.md` when the article has no companion files.
- Bundle card: `<topic>/<slug>/<slug>.md` alongside verified standalone companion files (such as reusable reference implementations or minimal example scaffolds) inside `<topic>/<slug>/`.

Three dedicated knowledge sidecars share this storage contract while serving distinct cadences:

| Sidecar Workflow | Execution Mode | Primary Job |
| --- | --- | --- |
| `sidecar-knowledge-live` | Attached async background | Wakes after `#0` settles, distills verified session mechanisms and failure bounds into `<session>/knowledge/`, and repairs disproved cards |
| `sidecar-knowledge-distill` | One-shot post-session | Consolidates durable, hardware-parameterized lessons from `--reference` sessions into a target public or private package |
| `sidecar-knowledge-survey` | One-shot two-stage research | Synthesizes primary specs, upstream source repos, and full-text papers into a clean target package |

Idle `ResourceManager`, `Checker`, `Watchdog`, `Supervisor`, and `Knowledge` seats block on event-driven wakeups (queued work, peer messages, or explicit timers) at zero LLM token cost instead of polling in loops.

## Applicability and Boundaries

Apply Stigmergy coordination and frozen-prefix rotation to any multi-hour autonomous optimization or research workflow running across multiple concurrent seats.

Respect two key boundaries:

- Session knowledge isolation: Articles written to `<session>/knowledge/` during a run never auto-inject into unrelated future sessions; promote reusable findings explicitly via `sidecar-knowledge-distill` or curated packages under `knowledge/` or `local/knowledge/`.
- Hardware-scoped skills and knowledge slices: Mount only the packages and `<pkg>/<category>` slices relevant to each execution seat via `AgentAllocation.knowledge`, keeping oversight and blind-verification seats free of task-domain bias.

## Pitfalls and Troubleshooting

### Polling Idle Workers or Broadcasting Status Updates

Spawning shell sleep loops or broadcasting progress notes to every role wastes tokens and breaks KV-cache locality. Use native event-driven wakeups (`AWAIT_QUEUE`, `BLIND_CHECK`, peer messages, or self-scheduled timers) and let peers read `exploration_map.md`, `runtime/infra/`, `runtime/profiling/`, `runtime/resources/`, and `artifacts/` directly from disk.

### Mutating Mounted Packages In Place

Editing files under `<session>/runtime/knowledge/` breaks session reproducibility and diverges from `manifest.json`. When active experiments contradict a mounted card, cite the card path and counter-evidence in `record.md` and message `knowledge/knowledge-1` to publish a premise-scoped override or update inside `<session>/knowledge/`.

### Rotating Without Firsthand Transcript Pointers

Summarizing a retiring seat into a vague three-line prose note drops exact file paths, failed commands, and subtle hardware constraints. Persist `SeatHeritageBundle` text views via `persist_rotation_seat_heritage()` so the incoming seat can jump directly to exact line ranges in prior transcripts on demand.

## Related Work

- Pair coordination and rotation with immutable workflow directory contracts and safe inner switching in [workflow-directory-contracts-and-safe-inner-switching](../sdk-and-evolution/workflow-directory-contracts-and-safe-inner-switching/workflow-directory-contracts-and-safe-inner-switching.md).
- Pair Stigmergy artifacts with SQLite lineage, blind verification, and Watchdog governance in [exploration-lineage-blind-verification-and-watchdog-governance](../lineage-and-oversight/exploration-lineage-blind-verification-and-watchdog-governance.md).

## References

- [1] ForeRSI Base Agent and Frozen-Prefix Turn Lifecycle (`src/forersi/workflow_runtimes/base_agent.py`: `BaseAgent`, `AgentState`, `ExpectedToolCalls`).
- [2] ForeRSI Rotation Heritage and Transcript Text Views (`src/forersi/workflow_runtimes/handoffs/history.py`: `SeatHeritageBundle`, `persist_rotation_seat_heritage`, `build_seat_heritage_handoff_lines`).
- [3] ForeRSI Knowledge Store, Five-Tier Resolver, and Knowledge Sidecars (`src/forersi/workflow_runtimes/knowledge/store.py`, `src/forersi/workflow_runtimes/knowledge/resolver.py`, `src/forersi/workflows/sidecar/knowledge/agents.py`).
- [4] ForeRSI Unified Dual-Track Window Rotation Lifecycle (`src/forersi/agent_runtimes/lifecycle/cache_lifecycle.py`: `EXPLORER_REFLECT_ROTATION_COMPACTIONS`, `evaluate_explorer_reflect_lifecycle`, `evaluate_window_lifecycle`).
