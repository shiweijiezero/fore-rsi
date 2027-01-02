# Refine the Task-Inference Workflow

English | [简体中文](rsi-inference_zh.md)

Evolve ForeRSI's built-in `task-inference` workflow (`src/forersi/workflows/task/inference`) from inner-session run records and deliver a self-contained workflow directory runnable via `forersi --workflow <dir>` or live hot-switching.

## Launch

Attach to a live inner inference session to co-evolve the workflow alongside it, or point `--reference` at a completed session for offline diagnosis:

```text
forersi --session rsi-inference \
  --workflow rsi-default \
  --attach-inner <existing-session> \
  --task tasks/rsi-default/rsi-inference.md

forersi --session rsi-inference \
  --workflow rsi-default \
  --reference <prior-session> \
  --task tasks/rsi-default/rsi-inference.md
```

Replace `<existing-session>` or `<prior-session>` with a real local session name or directory path. To let `rsi-default` launch a fresh inner run automatically, omit both flags and provide the inner task command in this file or in chat.

## Task requirements

- Baseline `#0`: snapshot `src/forersi/workflows/task/inference` unmodified. Every candidate directory must run both standalone via `forersi --workflow <dir>` and via live hot-switch on an active session.
- Objectives: increase inner-session breakthrough rate per hour, keep multi-agent exploration and GPU evaluation collision-free, and reduce wasted LLM tokens and GPU cold-boot overhead.
- Permitted scope inside candidate directories: `workflow.py` and submodules, `prompts/` Jinja2 block overrides, and package-local `knowledge/` articles.
- Fixed boundaries: do not modify `src/forersi/` core runtime source or active inner candidate worktrees, and do not hard-code single-incident recipes or workspace regex/AST linters.
- Cost budget: $80 combined outer and inner estimated API spend.

## Agent team

1 Supervisor (`high`), 1 cross-family Checker (`high`), and 1 Watchdog (`high`).

## Validation

1. Diagnose full raw inner transcripts, candidate diffs, and stage timing/cost breakdowns to trace bottlenecks to workflow mechanisms.
2. Verify candidate loading, role prompt rendering, and hook behavior locally in Bash before touching GPU runs.
3. Validate net gain rate, GPU utilization, and token/compute cost via live hot-switch on an active inner session or a bounded inner comparison run.
