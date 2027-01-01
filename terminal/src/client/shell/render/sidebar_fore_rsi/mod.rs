// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright contributors to the Herdr and ForeRSI projects

//! Thin dumb renderer for the Python-authored ForeRSI sidebar tree and standard Herdr workspaces.

mod chrome;
mod controls;
mod graphics;

use std::collections::{HashMap, HashSet};

pub(in crate::client::shell) use chrome::{
    global_alert_uses_view_request, has_non_progress_global_alert,
    render_fore_rsi_global_alert_bar, sync_global_alert_state,
};
use chrome::{prepare_sidebar_bottom_chrome, render_sidebar_bottom_chrome};
#[cfg(test)]
pub(in crate::client::shell) use controls::with_test_ui_language_path;
pub(in crate::client::shell) use controls::{
    active_alert_kind_token, arm_or_confirm_workflow_finish, budget_button_target,
    expand_inner_session, expire_optimistic_deadlines, has_active_workflow_agents,
    has_workflow_agent_panes, is_inner_session_expanded, next_optimistic_deadline, progress_pane,
    request_fore_rsi_open_alert_detail, request_fore_rsi_open_budget,
    request_fore_rsi_resume_alert, request_fore_rsi_view_switch, request_workflow_resume,
    request_workflow_stop, resumable_session_dir, session_controls, toggle_inner_session_expanded,
    toggle_ui_language, ui_language_is_chinese, workflow_workspace_id,
};
use controls::{
    effective_viewed_inner_session, root_session_dir_for, root_session_dir_for_readonly,
    sidebar_model, token, VIEW_TOKEN,
};
pub(in crate::client::shell) use graphics::{
    brand_logo_placement, charts_overlay_blocks_surface_patch, charts_overlay_changed_on_disk,
    sync_and_collect_chart_placements,
};
use graphics::{render_brand_header_cells, BRAND_HEADER_ROWS};

use super::agent_sidebar::ordered_agent_pane_ids;
use super::sidebar::{
    displayed_workspace_status, render_parent_group_toggle, render_workspace_rows,
    workspace_entries, workspace_rows,
};
use super::*;
use crate::protocol::{ClientShellAgent, ClientShellPane, ForeRsiSidebarMember, ForeRsiTone};

const WORK_PROGRESS_LABEL: &str = "Work progress";
const WORK_PROGRESS_LABEL_ZH: &str = "工作进展";
const TERMINAL_LABEL: &str = "Terminal";
const TERMINAL_LABEL_ZH: &str = "终端";
const MEMBER_STATE_GAP: u16 = 1;

/// Single-owner ForeRSI sidebar state owned by `ClientShellState`.
#[derive(Default)]
pub(in crate::client::shell) struct ForeRsiSidebarState {
    controls: controls::ForeRsiControlsState,
    graphics: graphics::ForeRsiGraphicsState,
}

pub(super) fn tone_fg(tone: ForeRsiTone, palette: &Palette) -> ratatui::style::Color {
    match tone {
        ForeRsiTone::Green | ForeRsiTone::Ready => palette.green,
        ForeRsiTone::Blue => palette.blue,
        ForeRsiTone::Teal => palette.teal,
        ForeRsiTone::Mauve => palette.mauve,
        ForeRsiTone::Yellow | ForeRsiTone::Alert => palette.yellow,
        ForeRsiTone::Peach => palette.peach,
        ForeRsiTone::Red => palette.red,
        ForeRsiTone::Paused => palette.paused_slate(),
        ForeRsiTone::Retired => palette.overlay0,
        ForeRsiTone::Subtext => palette.subtext0,
    }
}

/// Shared right-aligned state column measured once across all member rows so scrolling never shifts.
#[derive(Clone, Copy, Default)]
struct MemberStateColumn {
    width: u16,
    compact: bool,
}

impl MemberStateColumn {
    fn measure<'a>(
        rows: impl Iterator<Item = &'a NavigationRow<'a>>,
        row_width: u16,
        is_zh: bool,
    ) -> Self {
        let (mut full_w, mut compact_w) = (0_u16, 0_u16);
        let (mut names, mut min_names) = (Vec::new(), Vec::new());
        for row in rows {
            let NavigationRow::ModelMember {
                member,
                depth,
                inner_rail,
                ..
            } = row
            else {
                continue;
            };
            let full = member.column_full.pick(is_zh);
            let compact = member.column_compact.pick(is_zh);
            if full.is_empty() && compact.is_empty() {
                continue;
            }
            full_w = full_w.max(display_width(full));
            compact_w = compact_w.max(display_width(if compact.is_empty() {
                full
            } else {
                compact
            }));
            let name_x = member_indent(*depth, *inner_rail)
                .saturating_add(display_width(&member.icon))
                .saturating_add(1);
            let label = member.display_name.as_str();
            let label_w = display_width(label);
            let min_w = u16::try_from(min_member_label_budget(label))
                .unwrap_or(4)
                .min(label_w);
            if !*inner_rail {
                min_names.push((name_x, min_w));
            }
            names.push((name_x, label_w));
        }
        let fits = |items: &[(u16, u16)], w: u16| {
            let res = w.saturating_add(MEMBER_STATE_GAP);
            items
                .iter()
                .all(|(x, lw)| x.saturating_add(*lw).saturating_add(res) <= row_width)
        };
        if fits(&names, full_w) || (full_w == compact_w && fits(&min_names, full_w)) {
            Self {
                width: full_w,
                compact: false,
            }
        } else if fits(&min_names, compact_w) {
            Self {
                width: compact_w,
                compact: true,
            }
        } else {
            Self {
                width: 0,
                compact: true,
            }
        }
    }

    fn pick_state_label<'a>(
        self,
        member: &'a ForeRsiSidebarMember,
        free_after_full_name: u16,
        is_zh: bool,
    ) -> Option<&'a str> {
        if self.width == 0 {
            return None;
        }
        if member.allow_slack_expand {
            let max_w = free_after_full_name.max(self.width);
            for cand in member.state_labels.pick(is_zh) {
                if !cand.is_empty() && display_width(cand) <= max_w {
                    return Some(cand.as_str());
                }
            }
        }
        let picked = if self.compact {
            let c = member.column_compact.pick(is_zh);
            if c.is_empty() {
                member.column_full.pick(is_zh)
            } else {
                c
            }
        } else {
            member.column_full.pick(is_zh)
        };
        (!picked.is_empty()).then_some(picked)
    }
}

#[derive(Clone, Copy)]
struct PlainPaneMember<'a> {
    pane: &'a ClientShellPane,
    agent: Option<&'a ClientShellAgent>,
    tab_label: Option<&'a str>,
}

enum NavigationRow<'a> {
    Workspace {
        entry: WorkspaceEntry,
        workspace: &'a ClientShellWorkspace,
    },
    Group {
        label: &'a str,
        depth: u16,
        inner_rail: bool,
    },
    ModelMember {
        member: &'a ForeRsiSidebarMember,
        focused: bool,
        depth: u16,
        inner_rail: bool,
    },
    PlainPane {
        member: PlainPaneMember<'a>,
        depth: u16,
    },
    InnerSession {
        name: &'a str,
        node_badge: &'a str,
        live: bool,
        expanded: bool,
        default_open: bool,
        active: bool,
    },
    InnerProgress {
        session_name: &'a str,
        label: &'a str,
        default_open: bool,
        focused: bool,
    },
}

enum EndpointNavigationRow<'a> {
    Endpoint {
        endpoint: &'a ClientShellEndpoint,
    },
    Content {
        endpoint: &'a ClientShellEndpoint,
        row: NavigationRow<'a>,
    },
}

fn reset_sidebar_hits(hits: &mut ShellHitMap, area: Rect, bottom_rows: u16) -> Rect {
    hits.sidebar_divider = Rect::new(area.right() - 1, area.y, 1, area.height);
    hits.sidebar_section_divider = Rect::default();
    hits.sidebar_resume = Rect::default();
    hits.sidebar_pause = Rect::default();
    hits.sidebar_finish = Rect::default();
    hits.sidebar_budget = Rect::default();
    let body = Rect::new(
        area.x,
        area.y,
        area.width - 1,
        area.height.saturating_sub(bottom_rows),
    );
    hits.workspace_body = body;
    hits.agent_body = Rect::default();
    hits.workspace_scrollbar = Rect::default();
    hits.agent_scrollbar = Rect::default();
    hits.workspace_scroll_metrics = None;
    hits.agent_scroll_metrics = None;
    hits.workspace_max_scroll = 0;
    body
}

fn apply_scroll_window(
    heights: &[u16],
    gaps: &[u16],
    body: Rect,
    reveal_target: Option<usize>,
    state: &mut ShellRenderState<'_>,
    hits: &mut ShellHitMap,
) -> (super::scroll::ListScrollMetrics, bool, u16) {
    if let Some(target) = reveal_target {
        *state.workspace_scroll = super::scroll::list_scroll_start_to_reveal(
            heights,
            gaps,
            body.height,
            *state.workspace_scroll,
            target,
        );
    }
    let metrics =
        super::scroll::list_scroll_metrics(heights, gaps, body.height, *state.workspace_scroll);
    *state.workspace_scroll = metrics
        .max_offset_from_bottom
        .saturating_sub(metrics.offset_from_bottom);
    *state.agent_scroll = 0;
    hits.workspace_scroll_metrics = Some(metrics);
    hits.workspace_max_scroll = metrics.max_offset_from_bottom;
    let show_scrollbar = metrics.max_offset_from_bottom > 0 && body.width > 1;
    let content_width = body.width.saturating_sub(u16::from(show_scrollbar));
    (metrics, show_scrollbar, content_width)
}

fn row_height(
    row: &NavigationRow<'_>,
    snapshot: &ClientShellSnapshot,
    collapsed_groups: &HashSet<String>,
    config: &ClientShellConfig,
) -> u16 {
    match row {
        NavigationRow::Workspace { entry, workspace } => workspace_rows(
            workspace,
            displayed_workspace_status(snapshot, workspace, collapsed_groups),
            entry.indented,
            &config.spaces,
        )
        .len()
        .max(1)
        .min(u16::MAX as usize) as u16,
        _ => 1,
    }
}

/// Render the unified tree and register pane/workspace hit targets.
pub(crate) fn render_sidebar(
    buffer: &mut Buffer,
    area: Rect,
    snapshot: &ClientShellSnapshot,
    config: &ClientShellConfig,
    state: &mut ShellRenderState<'_>,
    hits: &mut ShellHitMap,
    workflow_sidebar: bool,
) {
    render_sidebar_background(buffer, area, &config.palette);
    if area.height == 0 || area.width <= 1 {
        return;
    }
    let palette = &config.palette;
    let is_zh = config.fore_rsi && ui_language_is_chinese();
    let bottom_chrome =
        prepare_sidebar_bottom_chrome(area, Some(snapshot), config, state.fore_rsi_sidebar);
    let body = reset_sidebar_hits(hits, area, bottom_chrome.rows);
    let rows = navigation_rows(
        snapshot,
        config,
        state.collapsed_groups,
        state.fore_rsi_sidebar,
        workflow_sidebar,
        is_zh,
    );
    let heights: Vec<u16> = rows
        .iter()
        .map(|row| row_height(row, snapshot, state.collapsed_groups, config))
        .collect();
    let gaps: Vec<u16> = rows
        .iter()
        .enumerate()
        .map(|(idx, cur)| {
            let cur_inner = matches!(
                cur,
                NavigationRow::InnerProgress { .. }
                    | NavigationRow::Group {
                        inner_rail: true,
                        ..
                    }
                    | NavigationRow::ModelMember {
                        inner_rail: true,
                        ..
                    }
            );
            u16::from(match rows.get(idx + 1) {
                Some(
                    NavigationRow::Workspace { .. }
                    | NavigationRow::Group {
                        depth: 0,
                        inner_rail: false,
                        ..
                    },
                ) => true,
                Some(NavigationRow::InnerSession { .. }) if cur_inner => true,
                _ => false,
            })
        })
        .collect();

    let can_reveal = body.height > 1;
    let reveal_focused = can_reveal && std::mem::take(state.reveal_focused_workspace);
    let reveal_nav = can_reveal && std::mem::take(state.reveal_navigation_workspace);
    let target = (reveal_focused || reveal_nav).then(|| {
        rows.iter().position(|row| match row {
            NavigationRow::Workspace { workspace, .. } => {
                if reveal_nav {
                    state.selected_workspace_id.is_some_and(|t| {
                        t.matches(state.active_endpoint_id, &workspace.workspace_id)
                    })
                } else {
                    workspace.focused && !workflow_sidebar
                }
            }
            NavigationRow::ModelMember { focused, .. } => reveal_focused && *focused,
            NavigationRow::PlainPane { member, .. } => reveal_focused && member.pane.focused,
            NavigationRow::InnerProgress { focused, .. } => reveal_focused && *focused,
            NavigationRow::InnerSession { active, .. } => reveal_focused && *active,
            NavigationRow::Group { .. } => false,
        })
    });
    let (metrics, show_scrollbar, content_width) =
        apply_scroll_window(&heights, &gaps, body, target.flatten(), state, hits);
    let state_column = MemberStateColumn::measure(rows.iter(), content_width, is_zh);

    let mut y = body.y;
    for (index, row) in rows.iter().enumerate().skip(*state.workspace_scroll) {
        let height = heights[index].min(body.height);
        if y >= body.bottom() || y.saturating_add(height) > body.bottom() {
            break;
        }
        let (selected_workspace, dragged_workspace) = match row {
            NavigationRow::Workspace { workspace, .. } => (
                state
                    .selected_workspace_id
                    .is_some_and(|t| t.matches(state.active_endpoint_id, &workspace.workspace_id)),
                state.dragged_workspace_id == Some(workspace.workspace_id.as_str()),
            ),
            _ => (false, false),
        };
        let context = RowRenderContext {
            endpoint_id: &ClientEndpointId::Local,
            endpoint_active: true,
            multi_endpoint: false,
            snapshot,
            config,
            collapsed_groups: state.collapsed_groups,
            fore_rsi_sidebar: state.fore_rsi_sidebar,
            navigating: state.selected_workspace_id.is_some(),
            selected_workspace,
            dragged_workspace,
            state_column,
            is_zh,
        };
        render_row(
            buffer,
            Rect::new(body.x, y, content_width, height),
            row,
            &context,
            hits,
            palette,
        );
        y = y.saturating_add(height).saturating_add(gaps[index]);
    }
    if show_scrollbar {
        hits.workspace_scrollbar = Rect::new(body.right() - 1, body.y, 1, body.height);
        super::scroll::render_list_scrollbar(buffer, hits.workspace_scrollbar, metrics, palette);
    }
    if let Some(row) = state
        .workspace_drop_indicator_row
        .filter(|row| *row >= body.y && *row < body.bottom())
    {
        put_text(
            buffer,
            body.x,
            row,
            content_width,
            &"─".repeat(content_width as usize),
            Style::default().fg(palette.accent),
        );
    }
    render_sidebar_bottom_chrome(
        buffer,
        area,
        body.width,
        Some(snapshot),
        bottom_chrome,
        state.sidebar_is_light,
        config,
        state.fore_rsi_sidebar,
        hits,
    );
}

/// Render all endpoint roots, workspaces, and panes in one tree.
pub(crate) fn render_endpoint_sidebar(
    buffer: &mut Buffer,
    area: Rect,
    config: &ClientShellConfig,
    state: &mut ShellRenderState<'_>,
    hits: &mut ShellHitMap,
) {
    render_sidebar_background(buffer, area, &config.palette);
    if area.height == 0 || area.width <= 1 {
        return;
    }
    let palette = &config.palette;
    let is_zh = config.fore_rsi && ui_language_is_chinese();
    let empty_collapsed = HashSet::new();
    let rows = endpoint_navigation_rows(
        state.endpoints,
        state.collapsed_endpoints,
        state.collapsed_groups,
        state.remote_collapsed_groups,
        config,
        state.fore_rsi_sidebar,
        is_zh,
    );
    let active_snapshot = state
        .endpoints
        .iter()
        .find(|e| &e.endpoint_id == state.active_endpoint_id)
        .and_then(|e| e.snapshot.as_deref());
    let bottom_chrome =
        prepare_sidebar_bottom_chrome(area, active_snapshot, config, state.fore_rsi_sidebar);
    let body = reset_sidebar_hits(hits, area, bottom_chrome.rows);
    let heights: Vec<u16> = rows
        .iter()
        .map(|row| match row {
            EndpointNavigationRow::Endpoint { .. } => 1,
            EndpointNavigationRow::Content { endpoint, row } => {
                let collapsed =
                    crate::client::shell::endpoints::sidebar::collapsed_groups_for_endpoint(
                        state,
                        &endpoint.endpoint_id,
                    )
                    .unwrap_or(&empty_collapsed);
                row_height(row, snapshot_for(endpoint), collapsed, config)
            }
        })
        .collect();
    let gaps: Vec<u16> = rows
        .iter()
        .enumerate()
        .map(|(idx, row)| match (row, rows.get(idx + 1)) {
            (
                EndpointNavigationRow::Content {
                    endpoint,
                    row: NavigationRow::Workspace { .. },
                },
                Some(EndpointNavigationRow::Content {
                    endpoint: next,
                    row: NavigationRow::Workspace { entry, .. },
                }),
            ) if endpoint.endpoint_id == next.endpoint_id => {
                u16::from(!entry.indented) * config.spaces.row_gap
            }
            _ => 0,
        })
        .collect();

    let can_reveal = body.height > 1;
    let reveal_focused = can_reveal && std::mem::take(state.reveal_focused_workspace);
    let reveal_nav = can_reveal && std::mem::take(state.reveal_navigation_workspace);
    let target = (reveal_focused || reveal_nav).then(|| {
        rows.iter().position(|row| match row {
            EndpointNavigationRow::Content {
                endpoint,
                row: NavigationRow::Workspace { workspace, .. },
            } => {
                if reveal_nav {
                    state
                        .selected_workspace_id
                        .is_some_and(|t| t.matches(&endpoint.endpoint_id, &workspace.workspace_id))
                } else {
                    endpoint.endpoint_id == *state.active_endpoint_id && workspace.focused
                }
            }
            _ => false,
        })
    });
    let (metrics, show_scrollbar, content_width) =
        apply_scroll_window(&heights, &gaps, body, target.flatten(), state, hits);
    let state_column = MemberStateColumn::measure(
        rows.iter().filter_map(|row| match row {
            EndpointNavigationRow::Content { row, .. } => Some(row),
            EndpointNavigationRow::Endpoint { .. } => None,
        }),
        content_width,
        is_zh,
    );

    let mut y = body.y;
    for (index, row) in rows.iter().enumerate().skip(*state.workspace_scroll) {
        let height = heights[index].min(body.height);
        if y >= body.bottom() || y.saturating_add(height) > body.bottom() {
            break;
        }
        match row {
            EndpointNavigationRow::Endpoint { endpoint } => {
                let rect = Rect::new(body.x, y, content_width, height);
                let collapsed = state.collapsed_endpoints.contains(&endpoint.endpoint_id);
                let status_badge = crate::client::shell::endpoints::sidebar::render_endpoint_row(
                    buffer,
                    rect,
                    if collapsed { "▸" } else { "▾" },
                    endpoint,
                    &endpoint.endpoint_id == state.active_endpoint_id && collapsed,
                    state.machine_diagnostics,
                    palette,
                );
                hits.machines.push(MachineHit {
                    rect,
                    status_badge,
                    collapse_toggle: Rect::new(
                        rect.x.saturating_add(1),
                        rect.y,
                        u16::from(rect.width > 1),
                        1,
                    ),
                    endpoint_id: endpoint.endpoint_id.clone(),
                });
            }
            EndpointNavigationRow::Content { endpoint, row } => {
                let Some(snapshot) = endpoint.snapshot.as_deref() else {
                    continue;
                };
                let collapsed =
                    crate::client::shell::endpoints::sidebar::collapsed_groups_for_endpoint(
                        state,
                        &endpoint.endpoint_id,
                    )
                    .unwrap_or(&empty_collapsed);
                let selected = matches!(
                    row,
                    NavigationRow::Workspace { workspace, .. }
                        if state.selected_workspace_id.is_some_and(|t| {
                            t.matches(&endpoint.endpoint_id, &workspace.workspace_id)
                        })
                );
                let context = RowRenderContext {
                    endpoint_id: &endpoint.endpoint_id,
                    endpoint_active: &endpoint.endpoint_id == state.active_endpoint_id,
                    multi_endpoint: true,
                    snapshot,
                    config,
                    collapsed_groups: collapsed,
                    fore_rsi_sidebar: state.fore_rsi_sidebar,
                    navigating: state.selected_workspace_id.is_some(),
                    selected_workspace: selected,
                    dragged_workspace: false,
                    state_column,
                    is_zh,
                };
                render_row(
                    buffer,
                    Rect::new(body.x, y, content_width, height),
                    row,
                    &context,
                    hits,
                    palette,
                );
                if endpoint.status != ClientEndpointStatus::Online {
                    buffer.set_style(
                        Rect::new(body.x, y, content_width, height),
                        Style::default()
                            .fg(palette.overlay0)
                            .add_modifier(Modifier::DIM),
                    );
                }
            }
        }
        y = y.saturating_add(height).saturating_add(gaps[index]);
    }
    if show_scrollbar {
        hits.workspace_scrollbar = Rect::new(body.right() - 1, body.y, 1, body.height);
        super::scroll::render_list_scrollbar(buffer, hits.workspace_scrollbar, metrics, palette);
    }
    render_sidebar_bottom_chrome(
        buffer,
        area,
        body.width,
        active_snapshot,
        bottom_chrome,
        state.sidebar_is_light,
        config,
        state.fore_rsi_sidebar,
        hits,
    );
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn reveal_endpoint_pane(
    endpoints: &[ClientShellEndpoint],
    collapsed_endpoints: &mut HashSet<ClientEndpointId>,
    collapsed_groups: &mut HashSet<String>,
    remote_collapsed_groups: &mut HashMap<ClientEndpointId, HashSet<String>>,
    config: &ClientShellConfig,
    fore_rsi_sidebar: &mut ForeRsiSidebarState,
    endpoint_id: &ClientEndpointId,
    pane_id: &str,
) -> Option<usize> {
    collapsed_endpoints.remove(endpoint_id);
    if let Some(worktree_key) = endpoints
        .iter()
        .find(|e| &e.endpoint_id == endpoint_id)
        .and_then(|e| e.snapshot.as_deref())
        .and_then(|snap| {
            let pane = snap.panes.iter().find(|p| p.pane_id == pane_id)?;
            snap.workspaces
                .iter()
                .find(|w| w.workspace_id == pane.workspace_id)?
                .worktree
                .as_ref()
                .filter(|wt| wt.is_linked_worktree)
                .map(|wt| wt.key.clone())
        })
    {
        if endpoint_id.is_local() {
            collapsed_groups.remove(&worktree_key);
        } else {
            remote_collapsed_groups
                .entry(endpoint_id.clone())
                .or_default()
                .remove(&worktree_key);
        }
    }
    let is_zh = config.fore_rsi && ui_language_is_chinese();
    endpoint_navigation_rows(
        endpoints,
        collapsed_endpoints,
        collapsed_groups,
        remote_collapsed_groups,
        config,
        fore_rsi_sidebar,
        is_zh,
    )
    .iter()
    .position(|row| match row {
        EndpointNavigationRow::Content { endpoint, row }
            if &endpoint.endpoint_id == endpoint_id =>
        {
            match row {
                NavigationRow::ModelMember { member, .. } => member.matches_pane(Some(pane_id)),
                NavigationRow::PlainPane { member, .. } => member.pane.pane_id == pane_id,
                _ => false,
            }
        }
        _ => false,
    })
}

/// Pin the ForeRSI brand header and progress shortcut above the scrollable tree.
pub(super) fn render_progress_shortcuts(
    buffer: &mut Buffer,
    mut area: Rect,
    snapshot: &ClientShellSnapshot,
    config: &ClientShellConfig,
    state: &mut ShellRenderState<'_>,
    hits: &mut ShellHitMap,
    workflow_sidebar: bool,
) -> Rect {
    let pane = progress_pane(snapshot);
    let viewed_inner = effective_viewed_inner_session(state.fore_rsi_sidebar, snapshot);
    let root_dir = root_session_dir_for(state.fore_rsi_sidebar, snapshot);
    if config.fore_rsi && !state.sidebar_collapsed && area.width >= 16 && area.height >= 10 {
        render_sidebar_background(
            buffer,
            Rect::new(area.x, area.y, area.width, BRAND_HEADER_ROWS),
            &config.palette,
        );
        let brand_rect = Rect::new(area.x, area.y, area.width - 1, BRAND_HEADER_ROWS);
        hits.sidebar_brand = brand_rect;
        if !state.kitty_brand_logo {
            render_brand_header_cells(buffer, brand_rect, &config.palette, state.sidebar_is_light);
        }
        if config.mouse_capture {
            if let Some(progress) = pane {
                push_progress_hit(
                    hits,
                    brand_rect,
                    progress,
                    root_dir.as_deref(),
                    state.endpoints.len() > 1,
                    state.active_endpoint_id,
                );
            }
        }
        area = Rect::new(
            area.x,
            area.y + BRAND_HEADER_ROWS,
            area.width,
            area.height - BRAND_HEADER_ROWS,
        );
    }
    let Some(pane) = pane else {
        return area;
    };
    if area.width <= 1 || area.height <= 1 {
        return area;
    }
    let height = if area.height >= 4 { 2 } else { 1 };
    render_sidebar_background(
        buffer,
        Rect::new(area.x, area.y, area.width, height),
        &config.palette,
    );
    let row = Rect::new(area.x, area.y, area.width - 1, 1);
    let is_zh = config.fore_rsi && ui_language_is_chinese();
    let label = sidebar_model(snapshot)
        .map(|m| m.progress_label.pick(is_zh))
        .filter(|s| !s.is_empty())
        .unwrap_or(if is_zh {
            WORK_PROGRESS_LABEL_ZH
        } else {
            WORK_PROGRESS_LABEL
        });
    let focused = pane.focused && viewed_inner.is_none();
    if focused {
        buffer.set_style(row, Style::default().bg(config.palette.active_row_bg));
    }
    let marker_style = if focused {
        Style::default()
            .fg(config.palette.accent)
            .add_modifier(Modifier::BOLD)
    } else {
        Style::default().fg(config.palette.accent)
    };
    let text_style = if focused {
        Style::default()
            .fg(config.palette.text)
            .add_modifier(Modifier::BOLD)
    } else {
        marker_style
    };
    let end = put_segment(
        buffer,
        row.x,
        row.y,
        row.right(),
        if focused { " ◉ " } else { " ◈ " },
        marker_style,
    );
    put_text(
        buffer,
        end,
        row.y,
        row.right().saturating_sub(end),
        label,
        text_style,
    );
    if workflow_sidebar && config.mouse_capture && !config.fore_rsi {
        let lbl = format!("+ {TERMINAL_LABEL}");
        let w = display_width(&lbl).min(row.width);
        hits.sidebar_new_terminal = Rect::new(row.x, row.y + 1, w, 1);
        put_text(
            buffer,
            row.x,
            row.y + 1,
            w,
            &lbl,
            Style::default().fg(config.palette.overlay1),
        );
    }
    push_progress_hit(
        hits,
        row,
        pane,
        root_dir.as_deref(),
        state.endpoints.len() > 1,
        state.active_endpoint_id,
    );
    Rect::new(area.x, area.y + height, area.width, area.height - height)
}

fn push_progress_hit(
    hits: &mut ShellHitMap,
    rect: Rect,
    pane: &ClientShellPane,
    root_dir: Option<&str>,
    multi_endpoint: bool,
    active_endpoint_id: &ClientEndpointId,
) {
    if let Some(rdir) = root_dir {
        hits.fore_rsi_view_switches.push(ForeRsiViewSwitchHit {
            rect,
            progress_pane_id: pane.pane_id.clone(),
            root_session_dir: rdir.to_owned(),
            inner_session: None,
            default_open: false,
        });
    } else if multi_endpoint {
        hits.endpoint_agents
            .push((rect, active_endpoint_id.clone(), pane.pane_id.clone()));
    } else {
        hits.agents.push((rect, pane.pane_id.clone()));
    }
}

fn navigation_rows<'a>(
    snapshot: &'a ClientShellSnapshot,
    config: &ClientShellConfig,
    collapsed_groups: &HashSet<String>,
    fore_rsi_sidebar: &mut ForeRsiSidebarState,
    workflow_sidebar: bool,
    is_zh: bool,
) -> Vec<NavigationRow<'a>> {
    if let Some(model) = sidebar_model(snapshot) {
        return model_navigation_rows(
            snapshot,
            model,
            collapsed_groups,
            fore_rsi_sidebar,
            workflow_sidebar,
            is_zh,
        );
    }
    plain_workspace_navigation_rows(snapshot, config, collapsed_groups, workflow_sidebar)
}

fn model_navigation_rows<'a>(
    snapshot: &'a ClientShellSnapshot,
    model: &'a crate::protocol::ForeRsiSidebarModel,
    collapsed_groups: &HashSet<String>,
    fore_rsi_sidebar: &mut ForeRsiSidebarState,
    workflow_sidebar: bool,
    is_zh: bool,
) -> Vec<NavigationRow<'a>> {
    let focused_pane = snapshot.focused_pane_id.as_deref().or_else(|| {
        snapshot
            .panes
            .iter()
            .find(|p| p.focused)
            .map(|p| p.pane_id.as_str())
    });
    let mut rows = Vec::new();
    for group in &model.groups {
        let label = group.label.pick(is_zh);
        if !label.is_empty() {
            rows.push(NavigationRow::Group {
                label,
                depth: 0,
                inner_rail: false,
            });
        }
        let depth = u16::from(!label.is_empty());
        for member in &group.members {
            rows.push(NavigationRow::ModelMember {
                member,
                focused: member.matches_pane(focused_pane),
                depth,
                inner_rail: false,
            });
        }
    }

    if workflow_sidebar && !model.inner_sessions.is_empty() {
        let viewed_inner = effective_viewed_inner_session(fore_rsi_sidebar, snapshot);
        let progress_focused = progress_pane(snapshot).is_some_and(|p| p.focused);
        let inner_heading = model.inner_sessions_label.pick(is_zh);
        let progress_label = {
            let l = model.progress_label.pick(is_zh);
            if !l.is_empty() {
                l
            } else if is_zh {
                WORK_PROGRESS_LABEL_ZH
            } else {
                WORK_PROGRESS_LABEL
            }
        };
        if !inner_heading.is_empty() {
            rows.push(NavigationRow::Group {
                label: inner_heading,
                depth: 0,
                inner_rail: false,
            });
        }
        for entry in &model.inner_sessions {
            let default_open = entry.default_open
                || entry.live
                || viewed_inner.as_deref() == Some(entry.name.as_str());
            let expanded = is_inner_session_expanded(collapsed_groups, &entry.name, default_open);
            let progress_on_this =
                progress_focused && viewed_inner.as_deref() == Some(entry.name.as_str());
            let member_focused = entry
                .groups
                .iter()
                .flat_map(|g| g.members.iter())
                .any(|m| m.matches_pane(focused_pane));
            rows.push(NavigationRow::InnerSession {
                name: &entry.name,
                node_badge: &entry.node_badge,
                live: entry.live,
                expanded,
                default_open,
                active: progress_on_this || member_focused,
            });
            if expanded {
                rows.push(NavigationRow::InnerProgress {
                    session_name: &entry.name,
                    label: progress_label,
                    default_open,
                    focused: progress_on_this,
                });
                for group in &entry.groups {
                    let glabel = group.label.pick(is_zh);
                    if !glabel.is_empty() {
                        rows.push(NavigationRow::Group {
                            label: glabel,
                            depth: 1,
                            inner_rail: true,
                        });
                    }
                    let depth = 1 + u16::from(!glabel.is_empty());
                    for member in &group.members {
                        rows.push(NavigationRow::ModelMember {
                            member,
                            focused: member.matches_pane(focused_pane),
                            depth,
                            inner_rail: true,
                        });
                    }
                }
            }
        }
    }
    rows
}

fn plain_workspace_navigation_rows<'a>(
    snapshot: &'a ClientShellSnapshot,
    config: &ClientShellConfig,
    collapsed_groups: &HashSet<String>,
    workflow_sidebar: bool,
) -> Vec<NavigationRow<'a>> {
    let agents: HashMap<_, _> = snapshot
        .agents
        .iter()
        .map(|a| (a.pane_id.as_str(), a))
        .collect();
    let ranks: HashMap<_, _> = ordered_agent_pane_ids(snapshot, config.agent_panel_sort)
        .into_iter()
        .enumerate()
        .map(|(r, id)| (id, r))
        .collect();
    let workflow_workspace = workflow_workspace_id(snapshot);
    let mut by_ws: HashMap<&str, Vec<PlainPaneMember<'a>>> = HashMap::new();
    for pane in &snapshot.panes {
        if token(&pane.tokens, VIEW_TOKEN) == Some("progress") {
            continue;
        }
        let wf_pane = workflow_sidebar && workflow_workspace == Some(pane.workspace_id.as_str());
        if !wf_pane && !ranks.contains_key(&pane.pane_id) {
            continue;
        }
        let agent = agents.get(pane.pane_id.as_str()).copied();
        let tab_label = (wf_pane
            && agent.is_none()
            && pane.label.is_none()
            && !snapshot
                .panes
                .iter()
                .any(|o| o.tab_id == pane.tab_id && o.pane_id != pane.pane_id))
        .then(|| {
            snapshot
                .tabs
                .iter()
                .find(|t| t.tab_id == pane.tab_id)
                .map(|t| t.label.as_str())
        })
        .flatten();
        by_ws
            .entry(&pane.workspace_id)
            .or_default()
            .push(PlainPaneMember {
                pane,
                agent,
                tab_label,
            });
    }
    let show_ws = snapshot.workspaces.len() != 1 || workflow_workspace.is_none();
    let mut rows = Vec::new();
    for entry in workspace_entries(snapshot, collapsed_groups) {
        let Some(workspace) = snapshot.workspaces.get(entry.index) else {
            continue;
        };
        let depth = if show_ws {
            rows.push(NavigationRow::Workspace { entry, workspace });
            u16::from(entry.indented) + 1
        } else {
            0
        };
        if let Some(mut members) = by_ws.remove(workspace.workspace_id.as_str()) {
            members.sort_by_key(|m| ranks.get(&m.pane.pane_id).copied().unwrap_or(usize::MAX));
            rows.extend(
                members
                    .into_iter()
                    .map(|member| NavigationRow::PlainPane { member, depth }),
            );
        }
    }
    rows
}

fn endpoint_navigation_rows<'a>(
    endpoints: &'a [ClientShellEndpoint],
    collapsed_endpoints: &HashSet<ClientEndpointId>,
    collapsed_groups: &HashSet<String>,
    remote_collapsed_groups: &HashMap<ClientEndpointId, HashSet<String>>,
    config: &ClientShellConfig,
    fore_rsi_sidebar: &mut ForeRsiSidebarState,
    is_zh: bool,
) -> Vec<EndpointNavigationRow<'a>> {
    let empty = HashSet::new();
    let mut rows = Vec::new();
    for endpoint in endpoints {
        rows.push(EndpointNavigationRow::Endpoint { endpoint });
        if collapsed_endpoints.contains(&endpoint.endpoint_id) {
            continue;
        }
        let Some(snapshot) = endpoint.snapshot.as_deref() else {
            continue;
        };
        let groups = if endpoint.endpoint_id.is_local() {
            collapsed_groups
        } else {
            remote_collapsed_groups
                .get(&endpoint.endpoint_id)
                .unwrap_or(&empty)
        };
        rows.extend(
            navigation_rows(snapshot, config, groups, fore_rsi_sidebar, false, is_zh)
                .into_iter()
                .map(|row| EndpointNavigationRow::Content { endpoint, row }),
        );
    }
    rows
}

struct RowRenderContext<'a> {
    endpoint_id: &'a ClientEndpointId,
    endpoint_active: bool,
    multi_endpoint: bool,
    snapshot: &'a ClientShellSnapshot,
    config: &'a ClientShellConfig,
    collapsed_groups: &'a HashSet<String>,
    fore_rsi_sidebar: &'a ForeRsiSidebarState,
    navigating: bool,
    selected_workspace: bool,
    dragged_workspace: bool,
    state_column: MemberStateColumn,
    is_zh: bool,
}

fn draw_inner_rail(buffer: &mut Buffer, rect: Rect, palette: &Palette) {
    put_segment(
        buffer,
        rect.x,
        rect.y,
        rect.right(),
        " │",
        Style::default()
            .fg(palette.overlay0)
            .add_modifier(Modifier::DIM),
    );
}

fn render_row(
    buffer: &mut Buffer,
    rect: Rect,
    row: &NavigationRow<'_>,
    context: &RowRenderContext<'_>,
    hits: &mut ShellHitMap,
    palette: &Palette,
) {
    match row {
        NavigationRow::Workspace { entry, workspace } => {
            let status =
                displayed_workspace_status(context.snapshot, workspace, context.collapsed_groups);
            let ws_rows = workspace_rows(workspace, status, entry.indented, &context.config.spaces);
            render_workspace_rows(
                buffer,
                rect,
                status,
                context.config.status_indicators,
                entry,
                ws_rows,
                context.endpoint_active && workspace.focused,
                context.selected_workspace,
                context.navigating,
                context.dragged_workspace,
                palette,
            );
            let group_toggle = render_parent_group_toggle(
                buffer,
                rect,
                context.snapshot,
                entry.index,
                context.collapsed_groups,
                palette,
            );
            hits.workspaces.push(WorkspaceHit {
                rect,
                endpoint_id: context.endpoint_id.clone(),
                workspace_id: workspace.workspace_id.clone(),
                indented: entry.indented,
                group_toggle,
            });
        }
        NavigationRow::Group {
            label,
            depth,
            inner_rail,
        } => {
            let (x, style) = if *inner_rail {
                draw_inner_rail(buffer, rect, palette);
                (
                    rect.x.saturating_add(3),
                    Style::default().fg(palette.overlay1),
                )
            } else {
                (
                    rect.x.saturating_add(depth.saturating_mul(2)),
                    Style::default()
                        .fg(palette.overlay1)
                        .add_modifier(Modifier::BOLD),
                )
            };
            put_text(
                buffer,
                x,
                rect.y,
                rect.width.saturating_sub(x.saturating_sub(rect.x)),
                label,
                style,
            );
        }
        NavigationRow::ModelMember {
            member,
            focused,
            depth,
            inner_rail,
        } => {
            if *inner_rail {
                draw_inner_rail(buffer, rect, palette);
            }
            let x = rect.x.saturating_add(member_indent(*depth, *inner_rail));
            let tone_color = tone_fg(member.tone, palette);
            let base_style = if member.tone == ForeRsiTone::Retired {
                Style::default().fg(tone_color).add_modifier(Modifier::DIM)
            } else {
                Style::default().fg(tone_color)
            };
            let name_style = if member.muted_name {
                Style::default().fg(palette.subtext0)
            } else {
                base_style
            };
            let icon = if member.icon.is_empty() {
                "○"
            } else {
                member.icon.as_str()
            };
            let icon_w = display_width(icon);
            let name_x = x.saturating_add(icon_w + 1);
            let label = member.display_name.as_str();
            let free = rect.right().saturating_sub(
                name_x
                    .saturating_add(display_width(label))
                    .saturating_add(MEMBER_STATE_GAP),
            );
            let state_text = context
                .state_column
                .pick_state_label(member, free, context.is_zh);
            let eff_w = state_text.map_or(context.state_column.width, |t| {
                display_width(t).max(context.state_column.width)
            });
            let state_x = rect.right().saturating_sub(eff_w);
            let min_name_w = u16::try_from(min_member_label_budget(label))
                .unwrap_or(4)
                .min(rect.right().saturating_sub(name_x));
            let show_state = state_text.is_some()
                && state_x
                    >= name_x
                        .saturating_add(min_name_w)
                        .saturating_add(MEMBER_STATE_GAP);
            let name_limit = if show_state {
                state_x.saturating_sub(MEMBER_STATE_GAP)
            } else {
                rect.right()
            };
            let name_w = name_limit.saturating_sub(name_x);
            if context.endpoint_active && *focused {
                let hl = if *inner_rail && rect.width > 2 {
                    Rect::new(rect.x + 2, rect.y, rect.width - 2, rect.height)
                } else {
                    rect
                };
                buffer.set_style(hl, Style::default().bg(palette.active_row_bg));
            }
            put_text(buffer, x, rect.y, icon_w, icon, base_style);
            let trunc = truncate_member_label_preserving_seat(label, usize::from(name_w));
            put_text(
                buffer,
                name_x,
                rect.y,
                display_width(&trunc).min(name_w),
                &trunc,
                name_style,
            );
            if let Some(st) = state_text.filter(|_| show_state) {
                put_text(
                    buffer,
                    state_x,
                    rect.y,
                    rect.right().saturating_sub(state_x),
                    st,
                    base_style,
                );
            }
            if !member.pane_id.is_empty() {
                if context.multi_endpoint {
                    hits.endpoint_agents.push((
                        rect,
                        context.endpoint_id.clone(),
                        member.pane_id.clone(),
                    ));
                } else {
                    hits.agents.push((rect, member.pane_id.clone()));
                }
            }
        }
        NavigationRow::PlainPane { member, depth } => {
            use crate::api::types::AgentStatus;
            let x = rect.x.saturating_add(member_indent(*depth, false));
            let status = member
                .agent
                .map_or(AgentStatus::Unknown, |a| a.agent_status);
            let icon = status_icon(status, context.config.status_indicators);
            let icon_w = display_width(icon);
            let label = member
                .agent
                .and_then(|a| {
                    a.display_agent
                        .as_deref()
                        .or(a.name.as_deref())
                        .or(a.agent.as_deref())
                        .or(a.title.as_deref())
                })
                .or(member.pane.label.as_deref())
                .or(member.tab_label)
                .unwrap_or(if context.is_zh {
                    TERMINAL_LABEL_ZH
                } else {
                    TERMINAL_LABEL
                });
            if context.endpoint_active && member.pane.focused {
                buffer.set_style(rect, Style::default().bg(palette.active_row_bg));
            }
            put_text(
                buffer,
                x,
                rect.y,
                icon_w,
                icon,
                Style::default().fg(status_color(status, palette)),
            );
            let nx = x.saturating_add(icon_w + 1);
            put_text(
                buffer,
                nx,
                rect.y,
                rect.right().saturating_sub(nx),
                label,
                Style::default().fg(palette.subtext0),
            );
            if context.multi_endpoint {
                hits.endpoint_agents.push((
                    rect,
                    context.endpoint_id.clone(),
                    member.pane.pane_id.clone(),
                ));
            } else {
                hits.agents.push((rect, member.pane.pane_id.clone()));
            }
        }
        NavigationRow::InnerSession {
            name,
            node_badge,
            live,
            expanded,
            default_open,
            active,
        } => {
            if *active && !*expanded {
                buffer.set_style(rect, Style::default().bg(palette.active_row_bg));
            }
            let chev_end = put_segment(
                buffer,
                rect.x,
                rect.y,
                rect.right(),
                if *expanded { " ▾ " } else { " ▸ " },
                Style::default().fg(palette.overlay1),
            );
            let dot_end = put_segment(
                buffer,
                chev_end,
                rect.y,
                rect.right(),
                if *live { "● " } else { "○ " },
                Style::default().fg(if *live {
                    palette.green
                } else {
                    palette.overlay0
                }),
            );
            let badge_w = if node_badge.is_empty() {
                0
            } else {
                display_width(node_badge).saturating_add(1)
            };
            let right_lim = rect
                .right()
                .saturating_sub(if badge_w > 0 { badge_w + 1 } else { 0 });
            if right_lim > dot_end {
                let st = if *active || *live {
                    Style::default()
                        .fg(palette.text)
                        .add_modifier(Modifier::BOLD)
                } else {
                    Style::default().fg(palette.subtext0)
                };
                put_text(
                    buffer,
                    dot_end,
                    rect.y,
                    right_lim.saturating_sub(dot_end),
                    name,
                    st,
                );
            }
            if !node_badge.is_empty() && rect.width > badge_w.saturating_add(6) {
                put_text(
                    buffer,
                    rect.right().saturating_sub(badge_w),
                    rect.y,
                    display_width(node_badge),
                    node_badge,
                    Style::default().fg(if *active || *live {
                        palette.accent
                    } else {
                        palette.overlay1
                    }),
                );
            }
            let chev_w = chev_end.saturating_sub(rect.x);
            if chev_w > 0 {
                hits.fore_rsi_inner_toggles.push(ForeRsiInnerToggleHit {
                    rect: Rect::new(rect.x, rect.y, chev_w, rect.height),
                    inner_session: (*name).to_owned(),
                    default_open: *default_open,
                });
            }
            if let (Some(progress), Some(rdir)) = (
                progress_pane(context.snapshot),
                root_session_dir_for_readonly(context.fore_rsi_sidebar, context.snapshot),
            ) {
                let body_x = chev_end.min(rect.right());
                if rect.right() > body_x {
                    hits.fore_rsi_view_switches.push(ForeRsiViewSwitchHit {
                        rect: Rect::new(body_x, rect.y, rect.right() - body_x, rect.height),
                        progress_pane_id: progress.pane_id.clone(),
                        root_session_dir: rdir.into_owned(),
                        inner_session: Some((*name).to_owned()),
                        default_open: *default_open,
                    });
                }
            }
        }
        NavigationRow::InnerProgress {
            session_name,
            label,
            default_open,
            focused,
        } => {
            draw_inner_rail(buffer, rect, palette);
            if *focused && rect.width > 2 {
                buffer.set_style(
                    Rect::new(rect.x + 2, rect.y, rect.width - 2, rect.height),
                    Style::default().bg(palette.active_row_bg),
                );
            }
            let marker_style = if *focused {
                Style::default()
                    .fg(palette.accent)
                    .add_modifier(Modifier::BOLD)
            } else {
                Style::default().fg(palette.accent)
            };
            let text_style = if *focused {
                Style::default()
                    .fg(palette.text)
                    .add_modifier(Modifier::BOLD)
            } else {
                marker_style
            };
            let end = put_segment(
                buffer,
                rect.x.saturating_add(2),
                rect.y,
                rect.right(),
                if *focused { " ◉ " } else { " ◈ " },
                marker_style,
            );
            if rect.right() > end {
                put_text(
                    buffer,
                    end,
                    rect.y,
                    rect.right().saturating_sub(end),
                    label,
                    text_style,
                );
            }
            if let (Some(progress), Some(rdir)) = (
                progress_pane(context.snapshot),
                root_session_dir_for_readonly(context.fore_rsi_sidebar, context.snapshot),
            ) {
                hits.fore_rsi_view_switches.push(ForeRsiViewSwitchHit {
                    rect,
                    progress_pane_id: progress.pane_id.clone(),
                    root_session_dir: rdir.into_owned(),
                    inner_session: Some((*session_name).to_owned()),
                    default_open: *default_open,
                });
            }
        }
    }
}

fn snapshot_for(endpoint: &ClientShellEndpoint) -> &ClientShellSnapshot {
    endpoint
        .snapshot
        .as_deref()
        .expect("endpoint navigation content requires a snapshot")
}

fn member_indent(depth: u16, inner_rail: bool) -> u16 {
    if inner_rail {
        4
    } else if depth <= 1 {
        depth.saturating_mul(2)
    } else {
        3 + depth.saturating_sub(2).saturating_mul(2)
    }
}

fn split_seat_suffix(label: &str) -> Option<(&str, &str)> {
    let (head, digits) = label.rsplit_once('-')?;
    if !head.is_empty() && !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) {
        Some((head, &label[head.len()..]))
    } else {
        None
    }
}

fn min_member_label_budget(label: &str) -> usize {
    if let Some((head, tail)) = split_seat_suffix(label) {
        let first_w = head
            .chars()
            .next()
            .and_then(unicode_width::UnicodeWidthChar::width)
            .unwrap_or(1)
            .max(1);
        return usize::from(display_width(tail))
            .saturating_add(first_w)
            .saturating_add(1);
    }
    4
}

fn truncate_member_label_preserving_seat(label: &str, max_width: usize) -> String {
    if usize::from(display_width(label)) <= max_width {
        return label.to_owned();
    }
    if let Some((head, tail)) = split_seat_suffix(label) {
        let tail_w = usize::from(display_width(tail));
        if max_width >= tail_w.saturating_add(2) {
            let head_ell = crate::ui::truncate_end(head, max_width - tail_w);
            if !head_ell.is_empty() && head_ell != "…" {
                return format!("{head_ell}{tail}");
            }
        }
    }
    crate::ui::truncate_end(label, max_width)
}
