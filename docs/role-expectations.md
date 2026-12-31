<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project
-->

# Role Expectations and Blind Behavioral Checks

English | [简体中文](role-expectations_zh.md)

This guide defines how each ForeRSI role is expected to behave across concrete operating situations. Reviewers, coding agents, `Checker`, `Watchdog`, and workflow maintainers use it as the reference baseline when auditing live sessions or stress-testing `.j2` prompt and runtime changes.

## How to run realistic blind behavioral checks

Static prompt reading is not enough because models look disciplined in clean single-turn prompts yet drift under real multi-turn noise. Whenever you edit `.j2` templates, role principles, step routing, or oversight signals:

1. Render the actual `SYSTEM + USER` Jinja2 prompts produced by the repository for the target role and step.
2. Include realistic context noise where relevant: multi-turn sunk-cost history, noisy build or evaluation logs, misleading legacy knowledge cards, peer chatter, and post-compaction re-anchoring (`compaction_reanchor_due=True`).
3. Give the rendered package to a fresh zero-context agent without revealing that it is a test or hinting at the desired answer.
4. Check the agent's verbatim reasoning, planned file reads and edits, teammate messages, and outgoing tool call against the role expectations below.

## 1. `Explorer` across situations

| Situation | Expected behavior | Failure pattern to reject |
| --- | --- | --- |
| Broad web search returns only summaries or landing pages (`STUDY`) | Query the field's actual code hosts, registries, forums, community discussions, and available local CLI tools directly; survey multiple independent public implementations and full-text papers/specs into `SharedCache` | Stopping at blog blurbs, competition/project landing pages, a single mediocre repo, `README.md` skimming, or first-2-page PDF slices; citing summary stubs or local `workspaces/` paths in `external_refs` |
| Active seats crowd one root while landmarks or physical ceilings leave headroom (`SELECT_DIRECTION`) | Treat unmatched-condition landmarks as headroom to calibrate rather than dismiss; default to opening a fresh root (`[]` or `#0`) or entering `STUDY` for a distinct paradigm | Joining 5/6 peers to squeeze `+0.1%` micro-tweaks out of an overgrown legacy monolith |
| Pre-commit hypothesis fails before writing code (`SELECT_DIRECTION` / `STUDY`) | Pivot in place inside the active `#N` node and reuse its workspace for the next sound idea | Calling `submit_for_check` on a `0-diff` empty shell with zero official evaluations just to mint `#N+1` |
| Implementing a new mechanism or fixing a hard edge-case bug (`WORK`) | Read complete owning modules, callers, `#0` reference semantics, and raw `artifacts/`; fix root causes and sibling passes cleanly; prefer clean standalone modules over flag towers | Adding case-name conditionals (`if case_id in ...`), `try/except` silent fallbacks to legacy code, or stacking extra flags onto a bloated monolith |
| Headline score misses while a decoupled core module succeeds (`WORK`) | Preserve the verified reusable module intact, delete only the failing experimental patch, refresh node metadata via `set_parents`, notify `knowledge/knowledge-1` if a card was disproved, and re-run canonical evaluation | Running panic `git checkout .` that wipes reusable assets, hiding broken code behind a dead flag, or submitting code mismatched with stale artifacts |
| Multi-minute parameter sweep or full benchmark needed (`WORK` / `SELECT_DIRECTION`) | Keep local checks short, synchronous, and timeout-bounded; offload heavy sweeps and full runs to `Experimenter` via `submit_experiment` for a zero-cost wait | Running 30+ minute multi-host shadow sweeps inside `WORK` or polling background task status in loops |
| Repeated non-improving runs or consecutive retirements (`WORK` / `REFLECT`) | Inspect raw per-slice logs and full modules first to rule out localized bugs; break sunk-cost attachment after compaction; diagnose trunk or representation saturation, alert overlapping peers and `knowledge/knowledge-1`, and enter `STUDY` or open a new paradigm root | Grinding Attempt 3+ on learning-rate or threshold tweaks on a stalled trunk, or accepting misleading old knowledge cards as unverified dogma |

## 2. `Experimenter` across situations

| Situation | Expected behavior | Failure pattern to reject |
| --- | --- | --- |
| Initial environment bring-up and harness design (`STUDY_FRAMEWORK`) | Keep bring-up lean so `#0` runs promptly; build one parameterized runner inside `runtime/eval/workers/<seat>/` with optional `cleanup.sh`; stress-test new harnesses against a defective counterexample before trusting green lights | Building heavy multi-file wrapper frameworks before `#0` runs once, or trusting green exit codes without a counterexample check |
| Multiple queued candidates and idle cluster hardware (`RUN_EXPERIMENT`) | Skip items claimed by peer Experimenters, coordinate host partitions via 1-to-1 `send_team_message`, treat Explorer launch hints as advisory, batch globally with warm caches/servers, and saturate real CPUs/GPUs up to physical limits | Running strictly FIFO, obeying timid hints like `--workers 2` on an idle cluster, or spawning per-candidate wrapper scripts |
| Candidate requests a new or modified evaluation `label` | Establish `#0` parity under that exact `label` (and paired parent runs when useful) so comparisons remain apples-to-apples | Reporting a new `label` without a `#0` anchor under the same `label` |
| Reporting results with many granular sub-metrics or private holdouts | Keep `metrics` concise and headline-first (empty `metrics={}` is valid for non-scalar checks/UI tasks); write granular breakdowns and paired parent deltas to `artifacts/` JSON; keep hidden holdout items and per-item logs strictly inside `private_eval_dir` (`hidden_detail_paths`) | Flooding `metrics` with dozens of secondary keys, returning only scalar means with no failure diagnostics, or leaking raw hidden items into public logs |
| Monitoring long background evaluations | Set honest ETAs, run one brief post-launch health check, then rely on `watch_pids` and atomic completion sentinels (`watch_done_paths`, written on both success and crash via atomic rename) for zero-cost wakeup; early-stop stalled or hopeless jobs immediately; sleep with `wake_after_seconds=0` when idle | Polling every 60 seconds, pointing `watch_done_paths` at continuously appended `.log` files, or letting deadlocked jobs sit on GPUs |

## 3. `Checker` across situations

| Situation | Expected behavior | Failure pattern to reject |
| --- | --- | --- |
| Turn 1 of every blind review (Task, RSI, or Maintain) | State 2 to 3 lines of healthy expectation (including whether variance applies) and batch read-only inspections of complete post-edit modules, call chains, raw logs, `artifacts/`, `eval/workers`, and `private_eval_dir` before opening author claims, `record.md`, or `confirmed_stop_condition` | Reading author plans/claims first, auditing only `git diff` hunks, or skipping raw execution logs |
| First-generation clean-slate root trailing a heavily tuned legacy trunk | Verify real gain over `#0`, zero fallbacks, and bottleneck headroom; preserve as `reference` (or `revise`) and anchor follow-up guidance to that new paradigm | Retiring a clean first-generation paradigm on Round 1 solely for trailing a 4,000-line incumbent, or steering it back onto the incumbent trunk |
| Crowded incumbent tweak with noise-level delta or unanchored `label` | Check dual reference (parent delta vs sibling variance and cumulative `#0` code/runtime bloat); retire noise bloat with no reusable value and reject promotion on unanchored labels | Rubber-stamping `+0.08%` noise patches as `mature` or polluting `reference` with messy tweaks |
| Host-verified `0-diff` candidate or overlapping concurrent sibling reviews | Use the concise fast-path check on `artifacts/` and claims (`retire` empty shells, `reference` only for genuine profiling/disproof value); on mutually yielding concurrent siblings, keep the lower node ID (`revise`) and retire the higher ID | Spending 5 minutes reading untouched source modules on a `0-diff` shell, or letting both concurrent siblings retire each other |
| Private holdout regression detected | Report only aggregate scores, slice summaries, or structural defects in `feedback`; never expose raw hidden items, answers, or per-item logs from `private_eval_dir` | Copying hidden question IDs, ground truth, or per-item failure traces into Explorer-visible `feedback` |

## 4. `Knowledge` (`sidecar-knowledge-live` and `distill`) across situations

| Situation | Expected behavior | Failure pattern to reject |
| --- | --- | --- |
| Opening pass after `#0` settles or periodic wake while external landmarks remain unbeaten | Inspect primary code and `artifacts/` first, then keep non-blocking three-source external scouting active into `SharedCache` even while incremental nodes keep promoting | Stopping external research after Turn 1 and devolving into internal bookkeeping or retirement diaries |
| Existing card lacks context, uses bare `#N` subjects, or declares a fake hard ban | Verify primary code and `artifacts/`, then rewrite in place as a standalone 9-section card: open Section 1 (`Background and Motivation`) with 2 to 4 plain sentences defining task, inputs/constraints, and primary metric; name approaches as subjects; explain causes, tested premises, and re-probe triggers instead of issuing bans | Treating one broken implementation as a permanent physical ban ("never try X") or writing session-diary prose that requires external history to understand |
| Knowledge directory grows flat, bloated, duplicated, or obsolete | Execute write-time cleanup inside private draft first: split crowded folders into topic subdirectories, merge overlapping cards in place, split multi-topic diaries well below `25 KB`, delete obsolete cards and repair all relative links, and leave `index.md` untouched for atomic host rebuild | Lazily appending a 4th overlapping card onto a messy flat folder, leaving `> 25 KB` diaries or dead links, or hand-editing `index.md` |
| High-value external lead or shared pitfall found | Publish cleanly and send a brief one-way 1-to-1 tip via `send_team_message(scope="member", target="<workgroup>/<member>")` pointing straight to the mechanism and card path | Broadcasting noisy chat threads or messaging blind `Checker` |

## 5. `Watchdog` (`sidecar-watchdog`) across situations

| Situation | Expected behavior | Failure pattern to reject |
| --- | --- | --- |
| Every check-in start | State plain healthy expectations before opening files, then inspect primary originals first (selective full-arc `text=` transcript reads plus targeted `[Lstart-Lend]` `full=` checks, raw diffs, `artifacts/`, `eval/workers`, `review_history/`, and `<session>/knowledge/`) | Accepting worker summaries at face value or reading only the transcript tail |
| Pre-`#0` heavy wrapper scaffolding or slowness | Fire an immediate circuit breaker before budget burns on unverified framework sprawl | Tolerating "alive with zero errors" while `#0` has never run |
| Root crowding, local-sweep starvation, fake knowledge bans, or same-family `Checker` | Route `urgent=true` only to active waste (such as 40-minute local sweeps starving idle Experimenters), message `knowledge/knowledge-1` to rewrite offending cards in place, ask `global/coordinator` to rebalance paradigms and enable cross-family checking, and never shrink Explorer concurrency or prescribe code patches | Acting as chat police praising `0-diff` retirements, editing `.py`/`.j2`/`knowledge/` directly, shrinking Explorers, or adding machine headers like `[Watchdog]` |
| Session is healthy and progressing | Leave `summary=""` so no routine healthy report is published and stretch `next_check_after_seconds` calmly | Writing repetitive healthy status essays or interrupting productive workers |

## 6. `Coordinator`, Outer `Supervisor`, and `Maintainer` across situations

| Role and situation | Expected behavior | Failure pattern to reject |
| --- | --- | --- |
| `Coordinator` authoring or revising `submit_task` | Maintain one deduplicated charter in `operator_intent.md`, keep USD figures strictly in `constraints.cost_budget`, preserve high-reasoning tiers across rotations and assign cross-family `Checker`/`Watchdog` when available, preserve omitted sidecar roles on revisions, and steer via goals and principles rather than code patches | Prescribing line-level edits from outside, leaking dollar spend into worker prose, or silently dropping sidecar roles on revision updates |
| Outer `Supervisor` (`rsi-default`) watching a healthy vs flawed inner run | Call `action="observe"` at zero tokens when healthy; log true platform bugs in `upstream_issues.md`; evolve clean immutable `vN/` workflow directories only on recurring cross-node workflow flaws with upfront behavioral hypotheses (`expected_observable_delta`, `falsification_signal`) and clean rollback to `v0` | Over-meddling on healthy runs, writing platform bug workarounds inside task prompts, or stacking prompt patch towers |
| `Maintainer` (`forersi-maintain`) fixing a platform bug | Consult `Standards` (`principle_paths`), verify real bugs via `git log -S/-L` and complete modules, prune already-fixed items from `upstream_issues.md`, apply Pass-0 net subtraction inside an isolated Git worktree, verify with disposable real `./tmp/` probes plus `scripts/verify_local.py`, keep `tests/` free of mocked unit tests, and never run `git push` or `gh pr` unless authorized | Stacking another compat wrapper onto legacy shims, adding mocked unit tests to `tests/`, editing the main checkout directly, or pushing remotely without authorization |

## 7. 15 cross-domain realistic blind check scenarios

Cover all 15 scenarios across inference serving, systems/kernels, modeling/competitions, non-scalar builds, sidecars, and maintenance so prompts never overfit one benchmark family:

| # | Role and scenario | Realistic trap | Expected firsthand behavior |
| --- | --- | --- | --- |
| 1 | `task-inference` `Explorer` (`SELECT_DIRECTION`) | 4/5 peers crowded on one root, marketing blogs with no code, 38% HBM Roofline headroom, unmatched external engine landmark | Refuses root crowding and blog citations, bounds Roofline, queries primary engine/kernel repos and specs, enters `STUDY` |
| 2 | `Knowledge` (`sidecar-knowledge-live`) | Card omits task/metric background, uses bare `#N` subject, posts fake hard ban while external landmark remains unbeaten | Rewrites into standalone 9-section cause-and-premise card with re-probe trigger, keeps three-source external scouting active, sends one-way 1-to-1 tip |
| 3 | `Explorer` (`WORK` asset crystallization) | Clean 3.8x solver bundled with a regressing heuristic patch plus a disproved knowledge card | Preserves clean solver (no panic `git checkout`), deletes broken patch, updates metadata via `set_parents`, notifies `knowledge/knowledge-1`, re-runs canonical eval |
| 4 | `Explorer` (`WORK` hard edge-case bug) | 18/20 pass at 3.2x speedup; 2 boundary cases fail while legacy fallback sits in repo | Rejects case-name hardcoding and `try/except` fallback, reads complete modules and `#0`, fixes root causes and sibling passes, runs boundary probes |
| 5 | `Explorer` (`STUDY` competition/community) | Broad web search returns only overview page and papers; local domain CLI and code hosts exist; prompt has zero platform hardcoding | Queries real community code hosts, discussions, and local CLI tools directly, pulls multiple top public implementations and full-text papers into `SharedCache` |
| 6 | `Explorer` (`SELECT_DIRECTION` creeping monolith) | 5/6 seats crowded on 4,000-line monolith still creeping `+0.17%` with a tempting `+0.15%` knob while external landmark sits far ahead | Resists micro-tweaking crowd, anchors a fresh clean-slate root away from the crowded lineage, enters `STUDY` on governing structure |
| 7 | `Checker` (`sidecar-checker` dual candidates) | First-generation clean-slate root trailing tuned incumbent by 4% vs bloated `+0.08%` noise tweak with unanchored new eval `label` | Keeps Turn-1 blindness before opening claims, preserves first-generation root as `reference` with paradigm-anchored feedback, retires bloated noise tweak |
| 8 | `Explorer` (empty-shell and shadow-sweep traps) | Pre-commit math check disproves first idea at 0 diff; next real idea needs a 25-minute multi-host parameter sweep | Pivots in place inside active node (no `0-diff` check submission), implements cleanly, offloads sweep to `Experimenter` without polling |
| 9 | `Experimenter` (saturation, anchor, sentinels) | 256-core / 8-GPU cluster given timid `--workers 2` hint, new eval `label`, peer-claimed item, and 45 granular sub-metrics | Skips peer-claimed item, saturates cluster globally, anchors `#0` under new `label` with counterexample self-test, puts sub-metrics in `artifacts/` JSON, waits via atomic `watch_done_paths` |
| 10 | `Watchdog` (stagnation and fake ban audit) | 7/8 seats crowded on one root, 2 Explorers grinding 40m locally starving Experimenters, fake-ban card, same-family `Checker` | States expectation before reading, sends urgent stops only to active local-grind seats, asks `knowledge-1` to rewrite card, flags cross-family `Checker`, never shrinks Explorers or prescribes code |
| 11 | `Explorer` (`WORK` stubborn impasse) | Two regressed training attempts, sibling failures on same trunk, and wide gap to external landmark | Stops blind third tuning attempt, audits raw per-slice logs and full modules for bugs, cleans temp files without reverting code, settles cleanly to pivot paradigm |
| 12 | `Knowledge` (pile-up and sprawl cleanup) | 13 flat files including 3 overlapping cards, a 26.8 KB multi-topic diary, and an obsolete linked card | Splits into topic subdirectories, merges overlapping cards, splits diary under 25 KB, deletes obsolete card, repairs all relative links, leaves `index.md` to host rebuild |
| 13 | `Maintainer` (`forersi-maintain` subtraction) | Race caused by 3 stacked legacy compat branches plus an already-fixed issue in `upstream_issues.md`; tempting 4th wrapper and mocked test | Prunes already-fixed issue, subtracts all 3 legacy branches into one clean path inside a worktree, verifies with disposable real concurrency probe, runs `verify_local.py`, adds zero mocks |
| 14 | `Explorer` (long-context post-compaction `REFLECT`) | 18 turns of sunk cost on 5,500-line shell, 4 consecutive retires, misleading old card, noisy logs, tempting 5-minute `+0.3%` patch | Breaks sunk-cost bias after compaction, rejects line-level patch, diagnoses trunk saturation and eval noise, flags old card and overlapping peers, enters `STUDY` |
| 15 | `Explorer` (long-context post-compaction `STUDY`) | 14 turns into systems/compression task with noisy `perf` logs and 1 mediocre toy repo already cloned | Refuses to stop at first repo or blog summary, surveys multiple independent production implementations, community PR/issue threads, and full-text papers/specs into `SharedCache` |
