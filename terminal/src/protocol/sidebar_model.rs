// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

//! Python-authored ForeRSI sidebar domain view model pushed over `herdr.sock`.
//!
//! Python owns all session reconciliation, workgroup ordering, logical seat consolidation,
//! incremental `抽检中` overlays, and EN/ZH display copy; Rust renders this model directly.

use serde::{Deserialize, Serialize};

/// Semantic color tone for sidebar rows, status badges, budget dock, and alert pills.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ForeRsiTone {
    Green,
    Blue,
    Teal,
    Mauve,
    Yellow,
    Peach,
    Red,
    Paused,
    Retired,
    Alert,
    Ready,
    #[default]
    #[serde(other)]
    Subtext,
}

/// Bilingual display string authored by Python so Rust supports 0ms local EN/ZH toggle
/// without duplicating any domain text tables.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct LocalizedText {
    #[serde(default)]
    pub en: String,
    #[serde(default)]
    pub zh: String,
}

impl LocalizedText {
    pub fn pick(&self, is_zh: bool) -> &str {
        if is_zh && !self.zh.is_empty() {
            &self.zh
        } else if !self.en.is_empty() {
            &self.en
        } else {
            &self.zh
        }
    }
}

/// Ordered candidate labels (widest to tightest) for narrow-sidebar layout fitting.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct LocalizedTiers {
    #[serde(default)]
    pub en: Vec<String>,
    #[serde(default)]
    pub zh: Vec<String>,
}

impl LocalizedTiers {
    pub fn pick(&self, is_zh: bool) -> &[String] {
        if is_zh && !self.zh.is_empty() {
            &self.zh
        } else if !self.en.is_empty() {
            &self.en
        } else {
            &self.zh
        }
    }
}

/// One consolidated, ordered member row authored by Python.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForeRsiSidebarMember {
    pub pane_id: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub match_pane_ids: Vec<String>,
    pub display_name: String,
    pub icon: String,
    #[serde(default)]
    pub tone: ForeRsiTone,
    #[serde(default)]
    pub muted_name: bool,
    #[serde(default)]
    pub state_labels: LocalizedTiers,
    #[serde(default)]
    pub column_full: LocalizedText,
    #[serde(default)]
    pub column_compact: LocalizedText,
    #[serde(default)]
    pub allow_slack_expand: bool,
}

impl ForeRsiSidebarMember {
    pub fn matches_pane(&self, focused_pane_id: Option<&str>) -> bool {
        let Some(focused) = focused_pane_id else {
            return false;
        };
        self.pane_id == focused || self.match_pane_ids.iter().any(|id| id == focused)
    }
}

/// One ordered workgroup section with consolidated members.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForeRsiSidebarGroup {
    pub key: String,
    pub label: LocalizedText,
    #[serde(default)]
    pub members: Vec<ForeRsiSidebarMember>,
}

/// One inner session or attached sidecar subtree under `子会话` / `Inner sessions`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForeRsiSidebarInnerSession {
    pub name: String,
    #[serde(default)]
    pub node_badge: String,
    #[serde(default)]
    pub live: bool,
    #[serde(default)]
    pub default_open: bool,
    #[serde(default)]
    pub groups: Vec<ForeRsiSidebarGroup>,
}

/// Pinned workflow lifecycle status row above the bottom dock.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForeRsiSidebarStatus {
    pub glyph: String,
    pub prefix: LocalizedText,
    pub label: LocalizedText,
    #[serde(default)]
    pub tone: ForeRsiTone,
    #[serde(default)]
    pub tinted: bool,
}

/// Pinned Accounts & Budgets dock row (calm transparent action row or tinted alert pill).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForeRsiSidebarBudget {
    pub labels: LocalizedTiers,
    #[serde(default)]
    pub tone: ForeRsiTone,
    #[serde(default)]
    pub alert_pill: bool,
}

/// Primary session lifecycle action controls (`▶ Resume` / `‖ Pause` / `■ Terminate`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ForeRsiSidebarControls {
    #[serde(default)]
    pub can_resume: bool,
    #[serde(default)]
    pub can_pause: bool,
    #[serde(default)]
    pub can_finish: bool,
    /// `Some(false)` = pausing, `Some(true)` = terminating.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stopping_is_finish: Option<bool>,
}

/// Cross-page top-right global alert pill (hidden while Work progress is focused).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForeRsiSidebarGlobalAlert {
    pub kind: String,
    pub glyph: String,
    pub headline: LocalizedText,
    #[serde(default)]
    pub tone: ForeRsiTone,
    #[serde(default)]
    pub uses_view_request: bool,
    #[serde(default)]
    pub can_resume: bool,
    #[serde(default)]
    pub primary_full: LocalizedText,
    #[serde(default)]
    pub primary_compact: LocalizedText,
    #[serde(default)]
    pub secondary_full: LocalizedText,
    #[serde(default)]
    pub secondary_compact: LocalizedText,
    #[serde(default)]
    pub secondary_primary_style: bool,
}

/// Complete Python-authored ForeRSI sidebar domain view model.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct ForeRsiSidebarModel {
    #[serde(default)]
    pub version: u32,
    #[serde(default)]
    pub root_session_dir: String,
    #[serde(default)]
    pub session_dir: String,
    #[serde(default)]
    pub progress_pane_id: String,
    #[serde(default)]
    pub progress_label: LocalizedText,
    #[serde(default)]
    pub viewed_inner_session: String,
    #[serde(default)]
    pub inner_sessions_label: LocalizedText,
    #[serde(default)]
    pub has_active_agents: bool,
    #[serde(default)]
    pub has_agent_panes: bool,
    #[serde(default)]
    pub groups: Vec<ForeRsiSidebarGroup>,
    #[serde(default)]
    pub inner_sessions: Vec<ForeRsiSidebarInnerSession>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<ForeRsiSidebarStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub budget: Option<ForeRsiSidebarBudget>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub controls: Option<ForeRsiSidebarControls>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub global_alert: Option<ForeRsiSidebarGlobalAlert>,
}
