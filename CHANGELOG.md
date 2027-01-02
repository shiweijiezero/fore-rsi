<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Changelog

All notable changes to ForeRSI are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and ForeRSI uses [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.2] - 2027-01-02

### Added

- Unified SQLite WAL mailbox (`mailbox.sqlite3`): consolidated 18 fragmented inter-agent, steer, and Watchdog wakeup channels into two-phase `PENDING -> IN_FLIGHT -> ACKED/NACK` delivery with rotation-safe `logical_seat` addressing, `PRAGMA data_version` cross-process wakeups, and symmetric 4-harness delivery and preemption.
- Dual-form packaged knowledge bundles and FTS5 schema v5: replaced legacy probe scripts and `code_refs.md` conventions with flat `<topic>/<slug>.md` cards and `<topic>/<slug>/<slug>.md` companion bundles across 42 curated exemplar cards, BM25 field-weighted search, two-event `sidecar-knowledge-live` wakeups, and single-round batch blind review in `distill`/`survey`.
- Native 4-harness subagent symmetry (`max_subagents=10`): added the native Pi plugin (`subagent_ext.ts`) integrated with Pi RPC tracking, unified Pi usage accounting, real-time `/model` family synchronization, and hardened `tool_stdio` concurrency and cancellation.
- Per-process exclusive OAuth lease files (`leases/<host>--<pid>--<session_hash>.json`) with 60s heartbeats, zero warm-session auto-preemption, single-seat manual TUI Pin without ghost PID leases, and strict API-key vs OAuth credential isolation across all four harnesses (preserving custom `*_BASE_URL` and plural `*_API_KEYS` failover).

### Changed

- Unified `sidecar-checker` around 30m pure-`exploring` `spot_check` reviews and direct blind-`Checker` `stop_confirmation` closeout, removing the redundant `Coordinator.VERIFY_CLOSEOUT` approval gate and dead transitional closeout paths across runtimes, TUI, and docs.
- Redesigned `rsi-default` around an event-driven `Supervisor` loop with atomic workflow switching, safe rollback, and `upstream_issues.md` handoffs.
- Replaced dot-file mailboxes and external harness scrapers with native `herdr.sock` IPC, 0/1 binary host lifecycle, explicit `.remote-controls.jsonl` (`req_id` ACK), and a stdlib-only SSH bridge (`sessions/`).
- Rebuilt `AgentScheduler` around an in-memory `ExhaustionLedger` with `quota_epoch` pulse protection, replaced `tyro` with stdlib `argparse` subparsers, moved Textual `Work progress` onto declarative widgets and Python-owned sidebar state, and slimmed built-in inference skills (`profile-stage-bottlenecks` multi-backend streaming rewrite) and `forersi-maintain` skill plumbing.
- Subtracted over 13,500 net lines of unused upstream Herdr subsystems from the embedded Rust `terminal/` crate and achieved a net codebase reduction of more than 42,000 lines across Waves 1–7.

### Fixed

- Completed a 20-stream pre-release hardening audit across task/RSI/sidecar workflows, exploration pool lineage and `.private_eval` isolation, account leases and 4-harness runtimes, session portability and NFS host-heartbeat safety, TUI/reporting/utils (`process.py`, `paths.py`, `math_text.py`, cached `prompt_renderer.py`), and cross-OS Rust `terminal/` safety (Linux, macOS, Windows).
- Fixed CI lockfile enforcement (`uv sync --locked --no-install-project`) and removed stale `agent-client-protocol` lockfile entries.

## [0.1.1] - 2027-01-01

### Added

- Nonlinear 5-step `Explorer` `StateGraph` and pure `explorations/<id>/` storage: replaced linear branch trees and title-slugged directories with multi-parent SQLite `exploration_map.md` lineage, metadata-only `set_parents` (with disjoint-pivot title protection), and multi-root independent paradigm exploration.
- Verdict-free `ExperimentResultRecord` evaluation architecture: deleted the rigid evaluation-ladder DSL in favor of plain per-seat `Experimenter` scripts, multi-label results, `early_stopped` partial-run routing, isolated `.private_eval/<session>/` holdout storage (`hidden_detail_paths`), and `watch_pids`/`watch_done_paths` zero-cost completion wakeups.
- Standalone and attached sidecars (`sidecar-checker`, `sidecar-watchdog`, `sidecar-knowledge-{live,distill,survey}`): added parallel cross-family blind `Checker` verification with structural footprint/sibling-distribution ledgers, zero-idle-token resident `Watchdog` oversight, and 9-section standalone knowledge card curation with public path-leak validation.
- First-principles 3-layer prompt suite and 66 per-role behavioral scenarios (`docs/role-expectations/`): unified 3-plane primary research across mounted knowledge, local code/traces, and external primary sources, separated true task rules from replaceable baseline conventions, and added 5 deterministic safety and signal guards (including OS-level dynamic `git push` blocking in `forersi-maintain` when `allow_remote_pr_actions=False` and non-empty `inspected_primary_paths` on approved `Coordinator` closeouts).
- Pre-flight workflow check (`forersi check`): runs sub-second 0-token static checks over package structure, Jinja2 templates, declarative state graphs, and FastMCP tool schemas. Includes an interactive Textual inspector and a single-turn read-only cognitive walkthrough (`--static-only` and `--detach` supported).
- Mid-turn control and Turn-1 handoffs: added sub-second out-of-band `preempt_and_steer` and `kick_and_respawn` runtime primitives, live transcript pulse monitoring, four-section Turn-1 briefings, planned context-watermark rotation, and per-session live working registers.
- Multi-account EDF quota pool and 4-harness isolation: manage directory-isolated Antigravity, Codex, Claude Code, and Pi accounts from Accounts & Budgets without overwriting host credentials, schedule seats by earliest-deadline-first weekly/5h runway slack with concurrency caps, import Desktop `Antigravity.app` sign-in without cross-writing CLI tokens, and opt into detached quota-reset and crash recovery via `--auto-resume-on-quota-reset`.
- Full-channel native primary research and packaged knowledge: agents use native web search and `bash` (`curl`, `git clone --depth 1`, `gh`) to archive papers, tutorials, community implementations, and upstream repositories into `SharedCache` (`cache/{literature,repos}/`), paired with top-level `knowledge/` and `skills/` packages mounted dynamically per role (`--knowledge` and `--skill`).
- Session portability, NFS host heartbeats, and `--ssh` delta streaming: sessions snapshot external task files, active workflow overlays, baseline workspaces, and transcripts automatically; live NFS host heartbeats prevent cross-host stopped misreads and split-brain resumes, while remote `--ssh` attachments stream incremental state deltas locally without terminal freezes.
- Built-in Layer-3 repository maintenance workflow (`forersi-maintain`) paired with `.agents/skills/forersi-maintain/SKILL.md` and `scripts/verify_local.py` (supporting isolated clean-room wheel builds, `twine check --strict`, 3-OS `ty` and `cargo clippy`, and real end-to-end `pytest` verification).
- Community templates, automated labeling, and project policies: GitHub Discussions, YAML Issue Forms, fork-safe module auto-labeling (`.github/labeler.yml`), categorized release notes (`.github/release.yml`), `CHANGELOG.md`, `SECURITY.md`, and `CODE_OF_CONDUCT.md`.

### Changed

- Rewrote built-in task, RSI, maintenance, and sidecar workflows on centralized declarative `StateGraph` definitions, zero-prose physical telemetry headers, and on-disk Stigmergy coordination while preserving the public custom workflow SDK.
- Refocused `sidecar-watchdog` into a zero-idle-token anomaly-triggered Priority-0 circuit breaker with self-controlled `wake_policy` windows, evaluation-queue saturation checks, queued steering, drifted-turn respawn, and invalid/bug-inflated pool recalibration.
- Unified the Textual `Work progress` viewer onto a virtualized canvas with bracketed action pills, dark/light ANSI contrast themes, persistent subprocess progress chart workers, native interactive `Coordinator` attachment across child and SSH sessions, and automatic desktop GPU terminal handoff (`FORERSI_HOST_TERMINAL`).
- Removed hardcoded continuation round ceilings, fixed calendar quota-wait caps, and rigid pre-edit triage gates so agents pivot, restudy, or synthesize from primary measured evidence.
- Decoupled per-workflow documentation into sibling `README.md` files next to each `workflow.py` and added standalone bilingual documentation style guides (`docs/doc-style.md` and `docs/doc-style_zh.md`).
- Upgraded package development status in `pyproject.toml` from Alpha to Beta.

### Fixed

- Hardened Windows atomic file replacements against transient lock contention and preserved monotonic PID timestamps across system sleep and clock shifts.
- Deduplicated idle Explorer wakeups, fixed ephemeral failover and quota pool isolation, preserved `reference` measurements on soft check failures, isolated blind-check faults, and prevented stale local fallback resolution on `stop` and `delete`.
- Hardened Antigravity (`agy`) headless stream stall recovery, loopback MCP warmup retries, expired CLI sign-in alerts on Coordinator panes, file-backed CLI credential decoupling from Desktop `Antigravity.app` Keychain writes, and per-member `frsi_*` MCP tool-schema cache isolation and cleanup.

## [0.1.0] - 2026-12-13

### Added

- Three-layer RSI architecture with continuous role lifecycles, live `.workflow-switch` hot-swapping with sub-millisecond fault rollback, and prior workflow archival.
- Bilingual documentation portal, interactive website, animated README walkthrough, and runnable example tasks for CPU House Prices, SGLang GPU inference, and RSI workflow evolution.
- Built-in Rust terminal workspace and Textual `Work progress` viewer with exploration DAG, progress charts, team topology, cost breakdown, and knowledge base views across macOS, Linux, and Windows wheels.
- Native CLI adapters for Pi, Codex, Claude Code, and Antigravity with context-window compaction, cross-backend usage and cost tracking, and loopback MCP workflow tools.
- Cross-platform Ruff, Rust formatting, three-OS `cargo clippy`, and clean-room wheel verification in CI and pre-commit.

## [0.0.1] - 2026-12-06

### Added

- Initial public release of ForeRSI with multi-agent workflow runtime, isolated workspace provisioning, SQLite exploration pool, built-in terminal multiplexer, and CLI entry points (`forersi`, `fore-rsi`, `frsi`).

[Unreleased]: https://github.com/shiweijiezero/fore-rsi/compare/v0.1.2...HEAD
[0.1.2]: https://github.com/shiweijiezero/fore-rsi/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/shiweijiezero/fore-rsi/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/shiweijiezero/fore-rsi/compare/v0.0.1...v0.1.0
[0.0.1]: https://github.com/shiweijiezero/fore-rsi/releases/tag/v0.0.1
