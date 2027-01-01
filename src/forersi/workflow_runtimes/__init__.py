# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

"""Shared runtime primitives for scheduling agents, workgroups, tasks, and session artifacts."""

from pkgutil import resolve_name
from typing import TYPE_CHECKING

from forersi.workflow_runtimes.handoffs.prompt_filters import register_workflow_prompt_extensions

register_workflow_prompt_extensions()

if TYPE_CHECKING:
    from forersi.agent_runtimes.usage.pricing import ModelPricing, PricingTier
    from forersi.agent_runtimes.usage.summary import (
        MemberUsage,
        SessionUsageSummary,
        TokenUsage,
        collect_session_usage,
    )
    from forersi.workflow_runtimes.agent_scheduler import (
        AgentAllocation,
        AgentScheduler,
        Quota,
    )
    from forersi.workflow_runtimes.base_agent import (
        AgentState,
        BaseAgent,
    )
    from forersi.workflow_runtimes.base_workflow import (
        BaseWorkflow,
        ReferenceSession,
        SharedCache,
    )
    from forersi.workflow_runtimes.coordinator_agent import BaseCoordinatorAgent
    from forersi.workflow_runtimes.evaluation.report import (
        ExperimentMetricResult,
        ExperimentResultRecord,
        MetricTarget,
        read_private_eval_hidden_detail_paths,
    )
    from forersi.workflow_runtimes.exploration_pool import (
        ACTIVE_EXPLORATION_STATUSES,
        ExplorationItem,
        ExplorationPool,
        ExplorationSubmission,
        validate_and_select_parent_anchors,
    )
    from forersi.workflow_runtimes.exploration_pool.task import (
        ReferenceBenchmark,
        Task,
        TaskBudgets,
        TaskRevision,
        TaskStop,
        TaskSubmission,
    )
    from forersi.workflow_runtimes.handoffs.briefing import (
        MAX_TURN1_BRIEFING_BYTES,
        BriefingKind,
        HandoffSection,
        PendingHandoff,
    )
    from forersi.workflow_runtimes.knowledge.resolver import (
        ResolvedKnowledge,
        SnapshottedKnowledge,
        discover_available_knowledge,
        load_snapshotted_session_knowledge,
        resolve_builtin_knowledge_dir,
        resolve_knowledge_output_target,
        resolve_knowledge_specs,
        session_knowledge_snapshots_root,
        snapshot_session_knowledge,
    )
    from forersi.workflow_runtimes.knowledge.shared_docs import (
        MESSAGES_DIR_NAME,
        WORKGROUPS_SHARED_DIR_NAME,
        SharedDocEntry,
        SharedDocs,
        SharedVisibilityScope,
    )
    from forersi.workflow_runtimes.knowledge.store import (
        CompanionAsset,
        KnowledgeEntry,
        KnowledgeStore,
        KnowledgeTurnDiff,
        diff_knowledge_snapshots,
        initialize_empty_knowledge_tree,
        knowledge_template_path,
        rebuild_knowledge_index,
        restore_knowledge_files,
        snapshot_knowledge_files,
        validate_companion_overlay_tree,
        validate_knowledge_markdown,
        validate_knowledge_tree,
    )
    from forersi.workflow_runtimes.lead_checker_workflow import (
        LeadCheckerCheckpoint,
        LeadCheckerPoolWorkflow,
    )
    from forersi.workflow_runtimes.mailbox import (
        ControlCommand,
        ControlCommandStatus,
        CrossProcessMailboxWatcher,
        MailboxChannelSummary,
        MailboxMessage,
        MessageDelivery,
        MessagePriority,
        MessageStatus,
        SeatWakeBus,
        SessionMailbox,
    )
    from forersi.workflow_runtimes.monitoring.session_snapshot import (
        SessionSnapshot,
        build_checker_header,
        build_monitored_session_context,
        build_session_overview,
        build_status_header,
        capture_session_snapshot,
        resolve_monitored_session_target,
    )
    from forersi.workflow_runtimes.monitoring.watchdog_reports import WatchdogReports
    from forersi.workflow_runtimes.state_graph import (
        ExpectedToolCalls,
        InboxMessage,
        StateGraph,
        StateTransitionError,
        StepSpec,
        TransitionRecord,
    )
    from forersi.workflow_runtimes.subworkflows import (
        SubworkflowBinding,
        SubworkflowResult,
        delegate_subagent,
    )
    from forersi.workflow_runtimes.task_pool_workflow import TaskPoolWorkflow
    from forersi.workflow_runtimes.types import WorkflowState
    from forersi.workflow_runtimes.workflow_check.hygiene import (
        WorkflowHygieneReport,
        check_workflow_hygiene,
    )
    from forersi.workflow_runtimes.workflow_runner import WorkflowRunner
    from forersi.workflow_runtimes.workgroup import Workgroup, Workgroups
    from forersi.workflow_runtimes.workspaces.provisioning import (
        provision_workspace_checkout,
        prune_git_worktrees,
        remove_provisioned_workspace,
    )

LAZY_EXPORTS = {
    "ACTIVE_EXPLORATION_STATUSES": "forersi.workflow_runtimes.exploration_pool:ACTIVE_EXPLORATION_STATUSES",
    "AgentAllocation": "forersi.workflow_runtimes.agent_scheduler:AgentAllocation",
    "AgentScheduler": "forersi.workflow_runtimes.agent_scheduler:AgentScheduler",
    "AgentState": "forersi.workflow_runtimes.base_agent:AgentState",
    "BaseAgent": "forersi.workflow_runtimes.base_agent:BaseAgent",
    "BaseCoordinatorAgent": "forersi.workflow_runtimes.coordinator_agent:BaseCoordinatorAgent",
    "BaseWorkflow": "forersi.workflow_runtimes.base_workflow:BaseWorkflow",
    "BriefingKind": "forersi.workflow_runtimes.handoffs.briefing:BriefingKind",
    "CompanionAsset": "forersi.workflow_runtimes.knowledge.store:CompanionAsset",
    "ControlCommand": "forersi.workflow_runtimes.mailbox:ControlCommand",
    "ControlCommandStatus": "forersi.workflow_runtimes.mailbox:ControlCommandStatus",
    "CrossProcessMailboxWatcher": "forersi.workflow_runtimes.mailbox:CrossProcessMailboxWatcher",
    "ExpectedToolCalls": "forersi.workflow_runtimes.state_graph:ExpectedToolCalls",
    "ExperimentMetricResult": "forersi.workflow_runtimes.evaluation.report:ExperimentMetricResult",
    "ExperimentResultRecord": "forersi.workflow_runtimes.evaluation.report:ExperimentResultRecord",
    "ExplorationItem": "forersi.workflow_runtimes.exploration_pool:ExplorationItem",
    "ExplorationPool": "forersi.workflow_runtimes.exploration_pool:ExplorationPool",
    "ExplorationSubmission": "forersi.workflow_runtimes.exploration_pool:ExplorationSubmission",
    "HandoffSection": "forersi.workflow_runtimes.handoffs.briefing:HandoffSection",
    "InboxMessage": "forersi.workflow_runtimes.state_graph:InboxMessage",
    "KnowledgeEntry": "forersi.workflow_runtimes.knowledge.store:KnowledgeEntry",
    "KnowledgeStore": "forersi.workflow_runtimes.knowledge.store:KnowledgeStore",
    "KnowledgeTurnDiff": "forersi.workflow_runtimes.knowledge.store:KnowledgeTurnDiff",
    "LeadCheckerCheckpoint": "forersi.workflow_runtimes.lead_checker_workflow:LeadCheckerCheckpoint",
    "LeadCheckerPoolWorkflow": "forersi.workflow_runtimes.lead_checker_workflow:LeadCheckerPoolWorkflow",
    "MAX_TURN1_BRIEFING_BYTES": "forersi.workflow_runtimes.handoffs.briefing:MAX_TURN1_BRIEFING_BYTES",
    "MESSAGES_DIR_NAME": "forersi.workflow_runtimes.knowledge.shared_docs:MESSAGES_DIR_NAME",
    "MailboxChannelSummary": "forersi.workflow_runtimes.mailbox:MailboxChannelSummary",
    "MailboxMessage": "forersi.workflow_runtimes.mailbox:MailboxMessage",
    "MemberUsage": "forersi.agent_runtimes.usage.summary:MemberUsage",
    "MessageDelivery": "forersi.workflow_runtimes.mailbox:MessageDelivery",
    "MessagePriority": "forersi.workflow_runtimes.mailbox:MessagePriority",
    "MessageStatus": "forersi.workflow_runtimes.mailbox:MessageStatus",
    "MetricTarget": "forersi.workflow_runtimes.evaluation.report:MetricTarget",
    "ModelPricing": "forersi.agent_runtimes.usage.pricing:ModelPricing",
    "PendingHandoff": "forersi.workflow_runtimes.handoffs.briefing:PendingHandoff",
    "PricingTier": "forersi.agent_runtimes.usage.pricing:PricingTier",
    "Quota": "forersi.workflow_runtimes.agent_scheduler:Quota",
    "ReferenceBenchmark": "forersi.workflow_runtimes.exploration_pool.task:ReferenceBenchmark",
    "ReferenceSession": "forersi.workflow_runtimes.base_workflow:ReferenceSession",
    "ResolvedKnowledge": "forersi.workflow_runtimes.knowledge.resolver:ResolvedKnowledge",
    "SeatWakeBus": "forersi.workflow_runtimes.mailbox:SeatWakeBus",
    "SessionMailbox": "forersi.workflow_runtimes.mailbox:SessionMailbox",
    "SessionSnapshot": "forersi.workflow_runtimes.monitoring.session_snapshot:SessionSnapshot",
    "SessionUsageSummary": "forersi.agent_runtimes.usage.summary:SessionUsageSummary",
    "SharedCache": "forersi.workflow_runtimes.base_workflow:SharedCache",
    "SharedDocEntry": "forersi.workflow_runtimes.knowledge.shared_docs:SharedDocEntry",
    "SharedDocs": "forersi.workflow_runtimes.knowledge.shared_docs:SharedDocs",
    "SharedVisibilityScope": "forersi.workflow_runtimes.knowledge.shared_docs:SharedVisibilityScope",
    "SnapshottedKnowledge": "forersi.workflow_runtimes.knowledge.resolver:SnapshottedKnowledge",
    "StateGraph": "forersi.workflow_runtimes.state_graph:StateGraph",
    "StateTransitionError": "forersi.workflow_runtimes.state_graph:StateTransitionError",
    "StepSpec": "forersi.workflow_runtimes.state_graph:StepSpec",
    "SubworkflowBinding": "forersi.workflow_runtimes.subworkflows:SubworkflowBinding",
    "SubworkflowResult": "forersi.workflow_runtimes.subworkflows:SubworkflowResult",
    "Task": "forersi.workflow_runtimes.exploration_pool.task:Task",
    "TaskBudgets": "forersi.workflow_runtimes.exploration_pool.task:TaskBudgets",
    "TaskPoolWorkflow": "forersi.workflow_runtimes.task_pool_workflow:TaskPoolWorkflow",
    "TaskRevision": "forersi.workflow_runtimes.exploration_pool.task:TaskRevision",
    "TaskStop": "forersi.workflow_runtimes.exploration_pool.task:TaskStop",
    "TaskSubmission": "forersi.workflow_runtimes.exploration_pool.task:TaskSubmission",
    "TokenUsage": "forersi.agent_runtimes.usage.summary:TokenUsage",
    "TransitionRecord": "forersi.workflow_runtimes.state_graph:TransitionRecord",
    "WORKGROUPS_SHARED_DIR_NAME": "forersi.workflow_runtimes.knowledge.shared_docs:WORKGROUPS_SHARED_DIR_NAME",
    "WatchdogReports": "forersi.workflow_runtimes.monitoring.watchdog_reports:WatchdogReports",
    "WorkflowHygieneReport": "forersi.workflow_runtimes.workflow_check.hygiene:WorkflowHygieneReport",
    "WorkflowRunner": "forersi.workflow_runtimes.workflow_runner:WorkflowRunner",
    "WorkflowState": "forersi.workflow_runtimes.types:WorkflowState",
    "Workgroup": "forersi.workflow_runtimes.workgroup:Workgroup",
    "Workgroups": "forersi.workflow_runtimes.workgroup:Workgroups",
    "build_checker_header": "forersi.workflow_runtimes.monitoring.session_snapshot:build_checker_header",
    "build_monitored_session_context": "forersi.workflow_runtimes.monitoring.session_snapshot:build_monitored_session_context",
    "build_session_overview": "forersi.workflow_runtimes.monitoring.session_snapshot:build_session_overview",
    "build_status_header": "forersi.workflow_runtimes.monitoring.session_snapshot:build_status_header",
    "capture_session_snapshot": "forersi.workflow_runtimes.monitoring.session_snapshot:capture_session_snapshot",
    "check_workflow_hygiene": "forersi.workflow_runtimes.workflow_check.hygiene:check_workflow_hygiene",
    "collect_session_usage": "forersi.agent_runtimes.usage.summary:collect_session_usage",
    "delegate_subagent": "forersi.workflow_runtimes.subworkflows:delegate_subagent",
    "diff_knowledge_snapshots": "forersi.workflow_runtimes.knowledge.store:diff_knowledge_snapshots",
    "discover_available_knowledge": "forersi.workflow_runtimes.knowledge.resolver:discover_available_knowledge",
    "initialize_empty_knowledge_tree": "forersi.workflow_runtimes.knowledge.store:initialize_empty_knowledge_tree",
    "knowledge_template_path": "forersi.workflow_runtimes.knowledge.store:knowledge_template_path",
    "load_snapshotted_session_knowledge": "forersi.workflow_runtimes.knowledge.resolver:load_snapshotted_session_knowledge",
    "provision_workspace_checkout": "forersi.workflow_runtimes.workspaces.provisioning:provision_workspace_checkout",
    "prune_git_worktrees": "forersi.workflow_runtimes.workspaces.provisioning:prune_git_worktrees",
    "read_private_eval_hidden_detail_paths": "forersi.workflow_runtimes.evaluation.report:read_private_eval_hidden_detail_paths",
    "rebuild_knowledge_index": "forersi.workflow_runtimes.knowledge.store:rebuild_knowledge_index",
    "remove_provisioned_workspace": "forersi.workflow_runtimes.workspaces.provisioning:remove_provisioned_workspace",
    "resolve_builtin_knowledge_dir": "forersi.workflow_runtimes.knowledge.resolver:resolve_builtin_knowledge_dir",
    "resolve_knowledge_output_target": "forersi.workflow_runtimes.knowledge.resolver:resolve_knowledge_output_target",
    "resolve_knowledge_specs": "forersi.workflow_runtimes.knowledge.resolver:resolve_knowledge_specs",
    "resolve_monitored_session_target": "forersi.workflow_runtimes.monitoring.session_snapshot:resolve_monitored_session_target",
    "restore_knowledge_files": "forersi.workflow_runtimes.knowledge.store:restore_knowledge_files",
    "session_knowledge_snapshots_root": "forersi.workflow_runtimes.knowledge.resolver:session_knowledge_snapshots_root",
    "snapshot_knowledge_files": "forersi.workflow_runtimes.knowledge.store:snapshot_knowledge_files",
    "snapshot_session_knowledge": "forersi.workflow_runtimes.knowledge.resolver:snapshot_session_knowledge",
    "validate_and_select_parent_anchors": "forersi.workflow_runtimes.exploration_pool:validate_and_select_parent_anchors",
    "validate_companion_overlay_tree": "forersi.workflow_runtimes.knowledge.store:validate_companion_overlay_tree",
    "validate_knowledge_markdown": "forersi.workflow_runtimes.knowledge.store:validate_knowledge_markdown",
    "validate_knowledge_tree": "forersi.workflow_runtimes.knowledge.store:validate_knowledge_tree",
}

__all__ = [
    "ACTIVE_EXPLORATION_STATUSES",
    "MAX_TURN1_BRIEFING_BYTES",
    "MESSAGES_DIR_NAME",
    "WORKGROUPS_SHARED_DIR_NAME",
    "AgentAllocation",
    "AgentScheduler",
    "AgentState",
    "BaseAgent",
    "BaseCoordinatorAgent",
    "BaseWorkflow",
    "BriefingKind",
    "CompanionAsset",
    "ControlCommand",
    "ControlCommandStatus",
    "CrossProcessMailboxWatcher",
    "ExpectedToolCalls",
    "ExperimentMetricResult",
    "ExperimentResultRecord",
    "ExplorationItem",
    "ExplorationPool",
    "ExplorationSubmission",
    "HandoffSection",
    "InboxMessage",
    "KnowledgeEntry",
    "KnowledgeStore",
    "KnowledgeTurnDiff",
    "LeadCheckerCheckpoint",
    "LeadCheckerPoolWorkflow",
    "MailboxChannelSummary",
    "MailboxMessage",
    "MemberUsage",
    "MessageDelivery",
    "MessagePriority",
    "MessageStatus",
    "MetricTarget",
    "ModelPricing",
    "PendingHandoff",
    "PricingTier",
    "Quota",
    "ReferenceBenchmark",
    "ReferenceSession",
    "ResolvedKnowledge",
    "SeatWakeBus",
    "SessionMailbox",
    "SessionSnapshot",
    "SessionUsageSummary",
    "SharedCache",
    "SharedDocEntry",
    "SharedDocs",
    "SharedVisibilityScope",
    "SnapshottedKnowledge",
    "StateGraph",
    "StateTransitionError",
    "StepSpec",
    "SubworkflowBinding",
    "SubworkflowResult",
    "Task",
    "TaskBudgets",
    "TaskPoolWorkflow",
    "TaskRevision",
    "TaskStop",
    "TaskSubmission",
    "TokenUsage",
    "TransitionRecord",
    "WatchdogReports",
    "WorkflowHygieneReport",
    "WorkflowRunner",
    "WorkflowState",
    "Workgroup",
    "Workgroups",
    "build_checker_header",
    "build_monitored_session_context",
    "build_session_overview",
    "build_status_header",
    "capture_session_snapshot",
    "check_workflow_hygiene",
    "collect_session_usage",
    "delegate_subagent",
    "diff_knowledge_snapshots",
    "discover_available_knowledge",
    "initialize_empty_knowledge_tree",
    "knowledge_template_path",
    "load_snapshotted_session_knowledge",
    "provision_workspace_checkout",
    "prune_git_worktrees",
    "read_private_eval_hidden_detail_paths",
    "rebuild_knowledge_index",
    "remove_provisioned_workspace",
    "resolve_builtin_knowledge_dir",
    "resolve_knowledge_output_target",
    "resolve_knowledge_specs",
    "resolve_monitored_session_target",
    "restore_knowledge_files",
    "session_knowledge_snapshots_root",
    "snapshot_knowledge_files",
    "snapshot_session_knowledge",
    "validate_and_select_parent_anchors",
    "validate_companion_overlay_tree",
    "validate_knowledge_markdown",
    "validate_knowledge_tree",
]


def __getattr__(name: str) -> object:
    """Resolve workflow runtime symbols on first access."""
    target = LAZY_EXPORTS.get(name)
    if target is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = resolve_name(target)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    """Return sorted workflow runtime attributes including lazy SDK symbols."""
    return sorted([*globals(), *LAZY_EXPORTS])
