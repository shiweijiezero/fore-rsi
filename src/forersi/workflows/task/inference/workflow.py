# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Built-in `task-inference` workflow delivering bespoke inference code for a fixed target tuple.

`TaskInferenceWorkflow` specializes `TaskDefaultWorkflow` around one core thesis:
given one model architecture, one accelerator chip, and one specific cluster and workload state,
strip away general-purpose engine overhead and synthesize one cohesive, verified, customized
inference implementation.
"""

from collections.abc import Mapping, Sequence
from contextlib import suppress
from pathlib import Path
from typing import ClassVar, Literal

from forersi.utils.paths import AGENT_ACCESSIBLE_DIR_MODE
from forersi.workflow_runtimes.types import WorkflowState
from forersi.workflows.task.default import (
    KNOWLEDGE_DIR as DEFAULT_KNOWLEDGE_DIR,
)
from forersi.workflows.task.default import (
    PROMPTS_DIR as DEFAULT_PROMPTS_DIR,
)
from forersi.workflows.task.default.workflow import TaskDefaultWorkflow

from . import KNOWLEDGE_DIR, PROMPTS_DIR

__all__ = ["TaskInferenceWorkflow"]


class TaskInferenceWorkflow(TaskDefaultWorkflow):
    """Specialize the task execution loop for bespoke `(model x chip x cluster state)` inference code.

    Specialization architecture:
        Coordinator            --> lock fixed model/dtype, chip & deployment budget, and live cluster/workload
                                   targets into versioned `TaskSubmission`s and `operator_intent.md`
        Explorers              --> 3-step StateGraph (`EXPLORE <-> REFLECT` + unique `BLIND_CHECK` exit)
                                   launching at `t = 0` full concurrency across orthogonal kernel/runtime
                                   tracks, consulting `knowledge/` and `runtime/profiling/` as falsifiable
                                   priors, leasing hardware via `request_resource`/`release_resource`, and
                                   reporting objective measurements in-turn via `submit_result`
        ResourceManager        --> single-step (`MANAGE_RESOURCES <-> AWAIT_EVENT`) probing live chip SKU,
                                   interconnect (`topo`), NUMA, caches, warm daemons, and `<1s` hardware
                                   probe catalog in `runtime/resources/` and `runtime/infra/`
        sidecar-checker        --> 1-step isolated cross-family blind `Checker` verification
        sidecar-watchdog       --> zero-idle-token Priority-0 `Watchdog` pulse circuit-breaker (`preempt_and_steer`)
        sidecar-knowledge-live --> zero-idle-token empirical `Knowledge` curation into `<session>/knowledge/`
    """

    workflow_name = "task-inference"
    skills: ClassVar[tuple[str | Path, ...]] = ("inference",)
    default_high_reasoning_roles: ClassVar[tuple[str, ...]] = (
        "Explorer",
        "ResourceManager",
        "Checker",
        "Watchdog",
    )
    prompts_dirs: ClassVar[tuple[Path, ...]] = (PROMPTS_DIR, DEFAULT_PROMPTS_DIR)
    knowledge: ClassVar[tuple[str | Path, ...]] = ("general", "inference")
    knowledge_dirs: ClassVar[tuple[Path, ...]] = (
        DEFAULT_KNOWLEDGE_DIR,
        KNOWLEDGE_DIR,
    )

    @property
    def inference_cache_directory(self) -> Path:
        """Return the persistent per-workflow inference compiler and weight cache directory."""
        return self.shared_cache.workflow_dir(self.workflow_name).resolve()

    @property
    def inference_captures_directory(self) -> Path:
        """Return the session-scoped directory for 1-device sublayer captures."""
        return (self.runtime_directory / "captures").resolve()

    def _ensure_captures_directory(self) -> None:
        """Create `runtime/captures/` upfront so Turn-1 prompts never reference a missing path."""
        if not self.storage_abandoned:
            with suppress(OSError):
                self.inference_captures_directory.mkdir(
                    mode=AGENT_ACCESSIBLE_DIR_MODE, parents=True, exist_ok=True
                )

    def ensure_agent_working_directory(self) -> Path:
        """Materialize isolated session working directory and `runtime/captures/` on launch."""
        self._ensure_captures_directory()
        return super().ensure_agent_working_directory()

    async def run_workflow(self, workspace_id: str) -> Literal[WorkflowState.STOPPED] | None:
        """Ensure `runtime/captures/` exists before delegating to `TaskDefaultWorkflow.run_workflow`."""
        self._ensure_captures_directory()
        return await super().run_workflow(workspace_id)

    def _default_inference_kb_dir(self) -> Path | None:
        return next(
            (
                kb.directory
                for kb in self.session_knowledge
                if kb.slug == "inference" or kb.name == "inference"
            ),
            None,
        )

    def extra_prompt_context(self) -> dict[str, object]:
        """Expose session captures, inference knowledge, and persistent inference cache paths."""
        return {
            **super().extra_prompt_context(),
            "inference_cache_dir": self.inference_cache_directory,
            "inference_captures_dir": self.inference_captures_directory,
            "inference_kb_dir": self._default_inference_kb_dir(),
        }

    def render_role_prompt(
        self,
        template: str,
        context: Mapping[str, object] | None = None,
        *,
        exploration_id: str | None = None,
    ) -> str:
        """Resolve seat-scoped `inference_kb_dir` from `mounted_knowledge_slices` when present."""
        if context is not None and "mounted_knowledge_slices" in context:
            slices = context.get("mounted_knowledge_slices")
            if isinstance(slices, Sequence) and not isinstance(slices, str | bytes):
                if slices:
                    inf_entries = [
                        entry
                        for entry in slices
                        if isinstance(entry, Mapping)
                        and (entry.get("slug") == "inference" or entry.get("name") == "inference")
                    ]
                    if not inf_entries:
                        resolved_kb = None
                    elif len(inf_entries) == 1:
                        resolved_kb = inf_entries[0].get("focus_directory")
                    else:
                        resolved_kb = inf_entries[0].get("directory") or inf_entries[0].get(
                            "focus_directory"
                        )
                    context = {**context, "inference_kb_dir": resolved_kb}
                else:
                    context = {**context, "inference_kb_dir": None}
        return super().render_role_prompt(template, context, exploration_id=exploration_id)
