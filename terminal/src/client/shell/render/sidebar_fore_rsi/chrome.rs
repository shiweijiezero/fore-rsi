// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright contributors to the Herdr and ForeRSI projects

//! Dumb renderer for ForeRSI bottom dock chrome (status, budget, controls, footer) and global alert pill.

use std::borrow::Cow;

use super::super::*;
use super::controls::{
    active_alert_kind_token, budget_button_target, clear_resuming_alert, is_alert_resuming,
    is_confirming_finish, is_session_resuming, progress_pane, resumable_session_dir,
    root_session_dir_for, session_controls, session_stopping_mode, sidebar_model,
    ui_language_is_chinese, ForeRsiControlBar,
};
use crate::protocol::{
    ForeRsiSidebarBudget, ForeRsiSidebarGlobalAlert, ForeRsiSidebarStatus, ForeRsiTone,
};

pub(super) struct SidebarBottomChrome<'a> {
    pub(super) controls: Option<ForeRsiControlBar<'a>>,
    pub(super) budget: Option<&'a ForeRsiSidebarBudget>,
    pub(super) status: Option<&'a ForeRsiSidebarStatus>,
    pub(super) has_divider: bool,
    pub(super) has_controls_gap: bool,
    pub(super) has_footer_divider: bool,
    pub(super) rows: u16,
}

pub(super) fn prepare_sidebar_bottom_chrome<'a>(
    area: Rect,
    active_snapshot: Option<&'a ClientShellSnapshot>,
    config: &ClientShellConfig,
    fore_rsi_sidebar: &mut super::ForeRsiSidebarState,
) -> SidebarBottomChrome<'a> {
    let controls = if config.fore_rsi && config.mouse_capture && area.height >= 3 {
        active_snapshot.and_then(|s| session_controls(fore_rsi_sidebar, s))
    } else {
        None
    };
    let model = active_snapshot.and_then(sidebar_model);
    let has_budget_target = config.fore_rsi
        && config.mouse_capture
        && area.height >= 5
        && active_snapshot
            .and_then(|s| budget_button_target(fore_rsi_sidebar, s))
            .is_some();
    let budget = has_budget_target
        .then(|| model.and_then(|m| m.budget.as_ref()))
        .flatten();
    let status = (config.fore_rsi && area.height >= 4)
        .then(|| model.and_then(|m| m.status.as_ref()))
        .flatten();
    let base_rows = 1 + u16::from(budget.is_some()) + u16::from(status.is_some());
    let content_rows = base_rows.saturating_add(u16::from(controls.is_some()));
    let has_divider =
        config.fore_rsi && content_rows > 1 && area.height >= content_rows.saturating_add(4);
    let has_footer_divider =
        config.fore_rsi && controls.is_some() && area.height >= content_rows.saturating_add(5);
    let has_controls_gap = config.fore_rsi
        && controls.is_some()
        && (budget.is_some() || status.is_some())
        && area.height >= content_rows.saturating_add(7);
    let rows = content_rows
        .saturating_add(u16::from(has_divider))
        .saturating_add(u16::from(has_controls_gap))
        .saturating_add(u16::from(has_footer_divider));
    SidebarBottomChrome {
        controls,
        budget,
        status,
        has_divider,
        has_controls_gap,
        has_footer_divider,
        rows,
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn render_sidebar_bottom_chrome(
    buffer: &mut Buffer,
    area: Rect,
    body_width: u16,
    active_snapshot: Option<&ClientShellSnapshot>,
    chrome: SidebarBottomChrome<'_>,
    sidebar_is_light: bool,
    config: &ClientShellConfig,
    fore_rsi_sidebar: &mut super::ForeRsiSidebarState,
    hits: &mut ShellHitMap,
) {
    let footer_y = area.bottom() - 1;
    let mut y = footer_y;
    if chrome.has_footer_divider && y > area.y {
        y = y.saturating_sub(1);
        render_sidebar_dock_divider(
            buffer,
            Rect::new(area.x, y, body_width, 1),
            sidebar_is_light,
            config,
        );
    }
    if let Some(ctrl) = chrome.controls {
        y = y.saturating_sub(1);
        render_fore_rsi_control_bar(
            buffer,
            Rect::new(area.x, y, body_width, 1),
            ctrl,
            sidebar_is_light,
            fore_rsi_sidebar,
            hits,
        );
    }
    if chrome.has_controls_gap && y > area.y {
        y = y.saturating_sub(1);
    }
    if let Some(budget) = chrome.budget {
        y = y.saturating_sub(1);
        render_fore_rsi_budget_bar(
            buffer,
            Rect::new(area.x, y, body_width, 1),
            budget,
            sidebar_is_light,
            config,
            hits,
        );
    }
    if let Some(status) = chrome.status {
        y = y.saturating_sub(1);
        render_fore_rsi_workflow_status(
            buffer,
            Rect::new(area.x, y, body_width, 1),
            status,
            sidebar_is_light,
            config,
        );
    }
    if chrome.has_divider && y > area.y {
        y = y.saturating_sub(1);
        render_sidebar_dock_divider(
            buffer,
            Rect::new(area.x, y, body_width, 1),
            sidebar_is_light,
            config,
        );
    }
    let (dock_x, dock_w) = dock_inner_span(Rect::new(area.x, footer_y, body_width, 1));
    let aligned = body_width >= 20 && dock_w >= 4;
    let toggle_x = if aligned {
        dock_x.saturating_add(dock_w).saturating_sub(1)
    } else {
        area.right().saturating_sub(2)
    };
    let footer_rect = if aligned {
        Rect::new(dock_x, footer_y, dock_w.saturating_sub(2), 1)
    } else {
        Rect::new(area.x, footer_y, body_width.saturating_sub(1), 1)
    };
    render_footer(
        buffer,
        footer_rect,
        sidebar_is_light,
        config,
        active_snapshot
            .is_some_and(crate::client::shell::render::global_menu::global_menu_attention),
        hits,
    );
    hits.sidebar_toggle = Rect::new(
        toggle_x,
        footer_y,
        u16::from(area.width > 1),
        u16::from(area.height > 0),
    );
    put_text(
        buffer,
        hits.sidebar_toggle.x,
        hits.sidebar_toggle.y,
        hits.sidebar_toggle.width,
        "«",
        Style::default().fg(config.palette.overlay0),
    );
}

pub(in crate::client::shell) fn sync_global_alert_state(
    fore_rsi_sidebar: &mut super::ForeRsiSidebarState,
    snapshot: &ClientShellSnapshot,
) {
    if progress_pane(snapshot).is_none() || active_alert_kind_token(snapshot).is_none() {
        clear_resuming_alert(fore_rsi_sidebar);
    }
}

pub(in crate::client::shell) fn has_non_progress_global_alert(
    snapshot: &ClientShellSnapshot,
) -> bool {
    progress_pane(snapshot).is_some_and(|p| !p.focused) && active_global_alert(snapshot).is_some()
}

pub(in crate::client::shell) fn global_alert_uses_view_request(
    snapshot: &ClientShellSnapshot,
) -> bool {
    active_global_alert(snapshot).is_some_and(|alert| alert.uses_view_request)
}

fn active_global_alert(snapshot: &ClientShellSnapshot) -> Option<&ForeRsiSidebarGlobalAlert> {
    sidebar_model(snapshot)?
        .global_alert
        .as_ref()
        .filter(|alert| !alert.kind.is_empty())
}

#[allow(clippy::too_many_arguments)]
pub(in crate::client::shell) fn render_fore_rsi_global_alert_bar(
    buffer: &mut Buffer,
    pane_surface: Rect,
    snapshot: &ClientShellSnapshot,
    light_theme: bool,
    config: &ClientShellConfig,
    top_offset: u16,
    fore_rsi_sidebar: &mut super::ForeRsiSidebarState,
    hits: &mut ShellHitMap,
) -> Rect {
    use ratatui::style::Color;
    use ratatui::widgets::{Clear, Widget as _};

    hits.fore_rsi_alert_detail = Rect::default();
    hits.fore_rsi_alert_resume = Rect::default();
    hits.fore_rsi_alert_budget = Rect::default();
    let explicit_kind = active_alert_kind_token(snapshot);
    sync_global_alert_state(fore_rsi_sidebar, snapshot);
    if pane_surface.width < 22
        || pane_surface.height == 0
        || !has_non_progress_global_alert(snapshot)
    {
        return Rect::default();
    }
    let Some(alert) = active_global_alert(snapshot) else {
        return Rect::default();
    };
    let is_zh = ui_language_is_chinese();
    let root_dir = root_session_dir_for(fore_rsi_sidebar, snapshot).unwrap_or(Cow::Borrowed(""));
    let resuming = !root_dir.is_empty()
        && (is_alert_resuming(fore_rsi_sidebar, root_dir.as_ref(), explicit_kind)
            || is_session_resuming(fore_rsi_sidebar, root_dir.as_ref()));

    let (pill_bg, pill_fg, primary_bg) = alert_pill_colors(alert.tone, light_theme);
    let compact = pane_surface.width < 64;
    let can_primary = config.mouse_capture
        && alert.can_resume
        && (alert.uses_view_request || resumable_session_dir(fore_rsi_sidebar, snapshot).is_some());
    let primary_label: Option<&str> = if !can_primary {
        None
    } else if resuming {
        Some(match (compact, is_zh) {
            (true, true) => "[↻ 恢复…]",
            (true, false) => "[↻ Run…]",
            (false, true) => "[↻ 恢复中…]",
            (false, false) => "[↻ Resuming…]",
        })
    } else {
        let picked = if compact {
            alert.primary_compact.pick(is_zh)
        } else {
            alert.primary_full.pick(is_zh)
        };
        (!picked.is_empty()).then_some(picked)
    };
    let has_budget_target = budget_button_target(fore_rsi_sidebar, snapshot).is_some();
    let mut secondary_label: Option<&str> = if config.mouse_capture && has_budget_target {
        let picked = if compact {
            alert.secondary_compact.pick(is_zh)
        } else {
            alert.secondary_full.pick(is_zh)
        };
        (!picked.is_empty()).then_some(picked)
    } else {
        None
    };

    let max_pill_w = pane_surface.width.saturating_sub(1).min(88);
    let prefix = format!(" {} ", alert.glyph);
    let prefix_w = display_width(&prefix);
    let primary_w = primary_label.map_or(0, display_width);
    if !alert.secondary_primary_style && secondary_label.is_some() {
        let sec_w = secondary_label.map_or(0, display_width);
        let btns_w = primary_w
            .saturating_add(u16::from(primary_w > 0) * 2)
            .saturating_add(sec_w)
            .saturating_add(1);
        if max_pill_w
            .saturating_sub(prefix_w)
            .saturating_sub(btns_w)
            .saturating_sub(1)
            < 16
        {
            secondary_label = None;
        }
    }
    let secondary_w = secondary_label.map_or(0, display_width);
    let buttons_w = primary_w
        .saturating_add(u16::from(primary_w > 0) * 2)
        .saturating_add(secondary_w)
        .saturating_add(u16::from(secondary_w > 0));
    let avail_w = max_pill_w
        .saturating_sub(prefix_w)
        .saturating_sub(buttons_w)
        .saturating_sub(1);
    if avail_w < 6 {
        return Rect::default();
    }
    let raw_headline = alert.headline.pick(is_zh);
    let headline = if display_width(raw_headline) > avail_w {
        Cow::Owned(crate::ui::truncate_end(raw_headline, usize::from(avail_w)))
    } else {
        Cow::Borrowed(raw_headline)
    };
    let headline_w = display_width(headline.as_ref()).min(avail_w);
    let total_w = prefix_w
        .saturating_add(headline_w)
        .saturating_add(buttons_w)
        .saturating_add(1)
        .min(pane_surface.width);
    let y = pane_surface
        .y
        .saturating_add(top_offset)
        .min(pane_surface.bottom().saturating_sub(1));
    let x = pane_surface
        .right()
        .saturating_sub(total_w)
        .saturating_sub(u16::from(pane_surface.width > total_w));
    let rect = Rect::new(x, y, total_w, 1);

    Clear.render(rect, buffer);
    let base_style = Style::default()
        .fg(pill_fg)
        .bg(pill_bg)
        .add_modifier(Modifier::BOLD);
    buffer.set_style(rect, Style::default().bg(pill_bg));

    let right = rect.right();
    let after_prefix = put_segment(buffer, rect.x, rect.y, right, &prefix, base_style);
    let headline_limit = after_prefix.saturating_add(headline_w).min(right);
    put_text(
        buffer,
        after_prefix,
        rect.y,
        headline_limit.saturating_sub(after_prefix),
        headline.as_ref(),
        base_style,
    );
    if config.mouse_capture && headline_limit > rect.x && has_budget_target {
        hits.fore_rsi_alert_detail = Rect::new(rect.x, rect.y, headline_limit - rect.x, 1);
    }

    let mut cx = headline_limit;
    let accent_btn_style = Style::default()
        .fg(Color::Rgb(255, 255, 255))
        .bg(primary_bg)
        .add_modifier(Modifier::BOLD);
    if let Some(lbl) = primary_label {
        cx = cx.saturating_add(2).min(right);
        let w = primary_w.min(right.saturating_sub(cx));
        if w > 0 {
            let r = Rect::new(cx, rect.y, w, 1);
            buffer.set_style(r, accent_btn_style);
            put_text(buffer, r.x, r.y, r.width, lbl, accent_btn_style);
            if !resuming {
                hits.fore_rsi_alert_resume = r;
            }
            cx = r.right();
        }
    }
    if let Some(lbl) = secondary_label {
        cx = cx.saturating_add(1).min(right);
        let w = secondary_w.min(right.saturating_sub(cx));
        if w > 0 {
            let r = Rect::new(cx, rect.y, w, 1);
            let st = if alert.secondary_primary_style {
                accent_btn_style
            } else {
                base_style
            };
            buffer.set_style(r, st);
            put_text(buffer, r.x, r.y, r.width, lbl, st);
            hits.fore_rsi_alert_budget = r;
        }
    }
    rect
}

fn alert_pill_colors(
    tone: ForeRsiTone,
    light: bool,
) -> (
    ratatui::style::Color,
    ratatui::style::Color,
    ratatui::style::Color,
) {
    use ratatui::style::Color;
    match (tone, light) {
        (ForeRsiTone::Ready | ForeRsiTone::Green, true) => (
            Color::Rgb(236, 253, 245),
            Color::Rgb(6, 95, 70),
            Color::Rgb(5, 150, 105),
        ),
        (ForeRsiTone::Ready | ForeRsiTone::Green, false) => (
            Color::Rgb(16, 48, 38),
            Color::Rgb(110, 231, 183),
            Color::Rgb(5, 150, 105),
        ),
        (ForeRsiTone::Red, true) => (
            Color::Rgb(255, 241, 242),
            Color::Rgb(159, 18, 57),
            Color::Rgb(225, 29, 72),
        ),
        (ForeRsiTone::Red, false) => (
            Color::Rgb(62, 20, 32),
            Color::Rgb(253, 164, 175),
            Color::Rgb(225, 29, 72),
        ),
        (_, true) => (
            Color::Rgb(255, 251, 235),
            Color::Rgb(146, 64, 14),
            Color::Rgb(37, 99, 235),
        ),
        (_, false) => (
            Color::Rgb(56, 38, 14),
            Color::Rgb(252, 211, 77),
            Color::Rgb(37, 99, 235),
        ),
    }
}

fn render_footer(
    buffer: &mut Buffer,
    area: Rect,
    light_theme: bool,
    config: &ClientShellConfig,
    attention: bool,
    hits: &mut ShellHitMap,
) {
    if area.width == 0 || !config.mouse_capture {
        return;
    }
    if config.fore_rsi {
        render_fore_rsi_footer(buffer, area, light_theme, config, attention, hits);
        return;
    }
    let style = Style::default().fg(config.palette.overlay0);
    hits.new_workspace = Rect::new(area.x, area.y, 5.min(area.width), 1);
    put_text(
        buffer,
        area.x + 1,
        area.y,
        area.width.saturating_sub(1),
        "new",
        style,
    );
    let menu_w = display_width("menu")
        .saturating_add(if attention { 4 } else { 2 })
        .min(area.width);
    hits.global_launcher = Rect::new(area.right().saturating_sub(menu_w), area.y, menu_w, 1);
    let text_x = if attention {
        put_text(
            buffer,
            hits.global_launcher.x + 1,
            area.y,
            2.min(menu_w.saturating_sub(1)),
            "● ",
            Style::default()
                .fg(config.palette.accent)
                .add_modifier(Modifier::BOLD),
        );
        hits.global_launcher.x + 3
    } else {
        hits.global_launcher.x + 1
    };
    put_text(
        buffer,
        text_x,
        area.y,
        hits.global_launcher.right().saturating_sub(text_x),
        "menu",
        style,
    );
}

struct SidebarDockPalette {
    divider_fg: ratatui::style::Color,
    pill_bg: ratatui::style::Color,
    pill_fg: ratatui::style::Color,
    action_fg: ratatui::style::Color,
    muted_fg: ratatui::style::Color,
    chevron_fg: ratatui::style::Color,
    pause_icon_fg: ratatui::style::Color,
    finish_icon_fg: ratatui::style::Color,
    resume_bg: ratatui::style::Color,
    resume_icon_fg: ratatui::style::Color,
    resume_fg: ratatui::style::Color,
    confirm_bg: ratatui::style::Color,
    confirm_fg: ratatui::style::Color,
    alert_bg: ratatui::style::Color,
    alert_fg: ratatui::style::Color,
    ready_bg: ratatui::style::Color,
    ready_fg: ratatui::style::Color,
}

impl SidebarDockPalette {
    fn for_theme(light: bool) -> Self {
        use ratatui::style::Color::Rgb;
        if light {
            Self {
                divider_fg: Rgb(218, 223, 232),
                pill_bg: Rgb(230, 235, 242),
                pill_fg: Rgb(31, 41, 55),
                action_fg: Rgb(55, 65, 81),
                muted_fg: Rgb(115, 126, 146),
                chevron_fg: Rgb(156, 166, 184),
                pause_icon_fg: Rgb(180, 105, 14),
                finish_icon_fg: Rgb(190, 46, 74),
                resume_bg: Rgb(224, 244, 233),
                resume_icon_fg: Rgb(16, 138, 86),
                resume_fg: Rgb(15, 92, 62),
                confirm_bg: Rgb(252, 230, 234),
                confirm_fg: Rgb(176, 26, 52),
                alert_bg: Rgb(254, 243, 214),
                alert_fg: Rgb(146, 64, 14),
                ready_bg: Rgb(223, 243, 234),
                ready_fg: Rgb(15, 92, 62),
            }
        } else {
            Self {
                divider_fg: Rgb(45, 49, 66),
                pill_bg: Rgb(36, 42, 56),
                pill_fg: Rgb(226, 232, 240),
                action_fg: Rgb(203, 213, 225),
                muted_fg: Rgb(138, 148, 168),
                chevron_fg: Rgb(98, 108, 128),
                pause_icon_fg: Rgb(245, 194, 107),
                finish_icon_fg: Rgb(240, 113, 134),
                resume_bg: Rgb(24, 48, 38),
                resume_icon_fg: Rgb(74, 222, 128),
                resume_fg: Rgb(209, 247, 226),
                confirm_bg: Rgb(58, 26, 36),
                confirm_fg: Rgb(255, 192, 202),
                alert_bg: Rgb(58, 42, 18),
                alert_fg: Rgb(252, 211, 77),
                ready_bg: Rgb(26, 53, 43),
                ready_fg: Rgb(134, 239, 172),
            }
        }
    }
}

fn dock_inner_span(area: Rect) -> (u16, u16) {
    let inset = u16::from(area.width >= 18);
    (
        area.x.saturating_add(inset),
        area.width.saturating_sub(inset.saturating_mul(2)),
    )
}

fn render_dock_pill(
    buffer: &mut Buffer,
    rect: Rect,
    label: &str,
    text_style: Style,
    icon_style: Option<Style>,
    centered: bool,
) {
    if rect.width == 0 || rect.height == 0 {
        return;
    }
    buffer.set_style(rect, text_style);
    let label_w = display_width(label);
    let pad = if centered {
        rect.width.saturating_sub(label_w) / 2
    } else {
        u16::from(rect.width > label_w)
    };
    let text_x = rect.x.saturating_add(pad);
    if let (Some(ic_style), Some(first)) = (icon_style, label.chars().next()) {
        let len = first.len_utf8();
        let after = put_segment(
            buffer,
            text_x,
            rect.y,
            rect.right(),
            &label[..len],
            ic_style,
        );
        put_text(
            buffer,
            after,
            rect.y,
            rect.right().saturating_sub(after),
            &label[len..],
            text_style,
        );
    } else {
        put_text(
            buffer,
            text_x,
            rect.y,
            rect.right().saturating_sub(text_x),
            label,
            text_style,
        );
    }
}

fn render_sidebar_dock_divider(
    buffer: &mut Buffer,
    area: Rect,
    light: bool,
    config: &ClientShellConfig,
) {
    let (line_x, line_w) = dock_inner_span(area);
    if area.height == 0 || line_w == 0 {
        return;
    }
    let dock = SidebarDockPalette::for_theme(light);
    put_text(
        buffer,
        line_x,
        area.y,
        line_w,
        &"─".repeat(usize::from(line_w)),
        Style::default()
            .fg(dock.divider_fg)
            .bg(config.palette.sidebar_bg),
    );
}

fn sidebar_footer_text_fg(light: bool, config: &ClientShellConfig) -> ratatui::style::Color {
    use crate::host_term::theme::{HostAppearance, RgbColor};
    use ratatui::style::Color;
    let (cand, want, fallback) = if light {
        (
            config.palette.subtext0,
            HostAppearance::Dark,
            Color::Rgb(100, 116, 139),
        )
    } else {
        (
            config.palette.overlay1,
            HostAppearance::Light,
            Color::Rgb(148, 163, 184),
        )
    };
    if let Color::Rgb(r, g, b) = cand {
        if (RgbColor { r, g, b }).inferred_appearance() == want {
            return Color::Rgb(r, g, b);
        }
    }
    fallback
}

fn render_fore_rsi_footer(
    buffer: &mut Buffer,
    area: Rect,
    light: bool,
    config: &ClientShellConfig,
    attention: bool,
    hits: &mut ShellHitMap,
) {
    use ratatui::style::Color;
    let is_zh = ui_language_is_chinese();
    let raw_menu = if is_zh { "菜单" } else { "menu" };
    let menu_w = display_width(raw_menu).saturating_add(if attention { 2 } else { 0 });
    let candidates: &[(Option<&str>, &str, u16)] = if is_zh {
        &[
            (Some("中文"), "后台运行", 4),
            (Some("中"), "后台运行", 2),
            (Some("中文"), "后台", 4),
            (Some("中"), "后台", 2),
            (None, "后台", 2),
        ]
    } else {
        &[
            (Some("中文"), "detach", 4),
            (Some("中"), "detach", 2),
            (None, "detach", 2),
        ]
    };
    let (zh_part, raw_detach) = candidates
        .iter()
        .copied()
        .find_map(|(cz, cd, gap)| {
            let lw = cz.map_or(2, |z| 3_u16.saturating_add(display_width(z)));
            (area.width
                >= lw
                    .saturating_add(display_width(cd))
                    .saturating_add(menu_w)
                    .saturating_add(gap))
            .then_some((cz, cd))
        })
        .unwrap_or((None, if is_zh { "后台" } else { "detach" }));
    let lang_w = zh_part.map_or(2, |z| 3_u16.saturating_add(display_width(z)));
    let detach_w = display_width(raw_detach);

    let bg = config.palette.sidebar_bg;
    let link_style = Style::default()
        .fg(sidebar_footer_text_fg(light, config))
        .bg(bg);
    let active_fg = if light {
        Color::Rgb(30, 41, 59)
    } else if let Color::Rgb(r, g, b) = config.palette.text {
        Color::Rgb(r, g, b)
    } else {
        Color::Rgb(241, 245, 249)
    };
    let active_style = Style::default()
        .fg(active_fg)
        .bg(bg)
        .add_modifier(Modifier::BOLD);
    let sep_fg = if light {
        Color::Rgb(168, 178, 194)
    } else if let Color::Rgb(r, g, b) = config.palette.overlay0 {
        Color::Rgb(r, g, b)
    } else {
        Color::Rgb(108, 112, 134)
    };
    let sep_style = Style::default().fg(sep_fg).bg(bg);

    let menu_slot_w = menu_w.min(area.width);
    let menu_x = area.right().saturating_sub(menu_slot_w);
    hits.global_launcher = Rect::new(menu_x, area.y, menu_slot_w, 1);
    if attention {
        let cur = put_segment(
            buffer,
            menu_x,
            area.y,
            hits.global_launcher.right(),
            "● ",
            Style::default()
                .fg(config.palette.accent)
                .bg(bg)
                .add_modifier(Modifier::BOLD),
        );
        let _ = put_segment(
            buffer,
            cur,
            area.y,
            hits.global_launcher.right(),
            raw_menu,
            link_style,
        );
    } else {
        put_text(
            buffer,
            menu_x,
            area.y,
            hits.global_launcher.width,
            raw_menu,
            link_style,
        );
    }

    if menu_x.saturating_sub(area.x) > lang_w {
        let lang_x = area.x.min(menu_x.saturating_sub(lang_w + 1));
        hits.language_toggle = Rect::new(
            area.x,
            area.y,
            lang_x.saturating_sub(area.x).saturating_add(lang_w),
            1,
        );
        let lang_right = lang_x.saturating_add(lang_w);
        if let Some(zh) = zh_part {
            let e1 = put_segment(
                buffer,
                lang_x,
                area.y,
                lang_right,
                "EN",
                if is_zh { link_style } else { active_style },
            );
            let e2 = put_segment(buffer, e1, area.y, lang_right, "/", sep_style);
            let _ = put_segment(
                buffer,
                e2,
                area.y,
                lang_right,
                zh,
                if is_zh { active_style } else { link_style },
            );
        } else {
            put_text(
                buffer,
                lang_x,
                area.y,
                lang_w,
                if is_zh { "EN" } else { "中" },
                active_style,
            );
        }
        let lang_end = hits.language_toggle.right();
        let mid_span = menu_x.saturating_sub(lang_end);
        if mid_span >= detach_w.saturating_add(2) {
            let dx = lang_end.saturating_add((mid_span - detach_w) / 2);
            hits.sidebar_detach = Rect::new(dx, area.y, detach_w, 1);
            put_text(buffer, dx, area.y, detach_w, raw_detach, link_style);
        }
    }
}

fn render_fore_rsi_workflow_status(
    buffer: &mut Buffer,
    area: Rect,
    status: &ForeRsiSidebarStatus,
    light: bool,
    config: &ClientShellConfig,
) {
    if area.width == 0 || area.height == 0 {
        return;
    }
    let is_zh = ui_language_is_chinese();
    let dock = SidebarDockPalette::for_theme(light);
    let (color, row_bg) = if status.tinted {
        let (bg, fg, _) = alert_pill_colors(status.tone, light);
        (fg, Some(bg))
    } else {
        (super::tone_fg(status.tone, &config.palette), None)
    };
    let (inner_x, inner_w) = dock_inner_span(area);
    let inner_right = inner_x.saturating_add(inner_w);
    if let Some(bg) = row_bg {
        buffer.set_style(
            Rect::new(inner_x, area.y, inner_w, 1),
            Style::default().bg(bg),
        );
    }
    let (glyph, prefix_name, label) = (
        status.glyph.as_str(),
        status.prefix.pick(is_zh),
        status.label.pick(is_zh),
    );
    let label_w = display_width(label);
    let full_w = display_width(glyph)
        .saturating_add(1)
        .saturating_add(display_width(prefix_name))
        .saturating_add(2)
        .saturating_add(label_w);
    let mut status_style = Style::default().fg(color).add_modifier(Modifier::BOLD);
    let mut prefix_style = Style::default().fg(if row_bg.is_some() {
        color
    } else {
        dock.muted_fg
    });
    if let Some(bg) = row_bg {
        status_style = status_style.bg(bg);
        prefix_style = prefix_style.bg(bg);
    }
    let start_x = inner_x.saturating_add(u16::from(row_bg.is_some() && inner_w > full_w));
    let end_x = inner_right.saturating_sub(u16::from(
        row_bg.is_some() && inner_w > full_w.saturating_add(1),
    ));
    if end_x.saturating_sub(start_x) >= full_w {
        let px = put_segment(
            buffer,
            start_x,
            area.y,
            end_x,
            &format!("{glyph} "),
            status_style,
        );
        let _ = put_segment(buffer, px, area.y, end_x, prefix_name, prefix_style);
        put_text(
            buffer,
            end_x.saturating_sub(label_w),
            area.y,
            label_w,
            label,
            status_style,
        );
    } else {
        let compact = format!("{glyph} {label}");
        let cx = inner_x.saturating_add(u16::from(
            row_bg.is_some() && inner_w > display_width(&compact),
        ));
        put_text(
            buffer,
            cx,
            area.y,
            inner_right.saturating_sub(cx),
            &compact,
            status_style,
        );
    }
}

fn render_fore_rsi_budget_bar(
    buffer: &mut Buffer,
    area: Rect,
    budget: &ForeRsiSidebarBudget,
    light: bool,
    config: &ClientShellConfig,
    hits: &mut ShellHitMap,
) {
    if area.width == 0 || area.height == 0 {
        return;
    }
    let is_zh = ui_language_is_chinese();
    let tiers = budget.labels.pick(is_zh);
    let Some(fallback) = tiers.last().map(String::as_str) else {
        return;
    };
    let (pill_x, pill_w) = dock_inner_span(area);
    let dock = SidebarDockPalette::for_theme(light);
    hits.sidebar_budget = area;
    let raw_label = tiers
        .iter()
        .map(String::as_str)
        .find(|cand| pill_w >= display_width(cand).saturating_add(2))
        .unwrap_or(fallback);

    if budget.alert_pill {
        let (fg, bg) = match budget.tone {
            ForeRsiTone::Ready | ForeRsiTone::Green => (dock.ready_fg, dock.ready_bg),
            _ => (dock.alert_fg, dock.alert_bg),
        };
        render_dock_pill(
            buffer,
            Rect::new(pill_x, area.y, pill_w, 1),
            raw_label,
            Style::default().fg(fg).bg(bg).add_modifier(Modifier::BOLD),
            None,
            false,
        );
        return;
    }

    let bg = config.palette.sidebar_bg;
    let inner_right = pill_x.saturating_add(pill_w);
    let show_chevron = pill_w >= display_width(raw_label).saturating_add(2);
    let limit = if show_chevron {
        inner_right.saturating_sub(2)
    } else {
        inner_right
    };
    if let Some(first) = raw_label.chars().next() {
        let len = first.len_utf8();
        let after = put_segment(
            buffer,
            pill_x,
            area.y,
            limit,
            &raw_label[..len],
            Style::default().fg(dock.muted_fg).bg(bg),
        );
        put_text(
            buffer,
            after,
            area.y,
            limit.saturating_sub(after),
            &raw_label[len..],
            Style::default().fg(dock.action_fg).bg(bg),
        );
    }
    if show_chevron && inner_right > pill_x {
        put_text(
            buffer,
            inner_right.saturating_sub(1),
            area.y,
            1,
            "›",
            Style::default().fg(dock.chevron_fg).bg(bg),
        );
    }
}

fn render_fore_rsi_control_bar(
    buffer: &mut Buffer,
    area: Rect,
    ctrl: ForeRsiControlBar<'_>,
    light: bool,
    fore_rsi_sidebar: &mut super::ForeRsiSidebarState,
    hits: &mut ShellHitMap,
) {
    if area.width == 0 || area.height == 0 {
        return;
    }
    let is_zh = ui_language_is_chinese();
    let dock = SidebarDockPalette::for_theme(light);
    let (inner_x, inner_w) = dock_inner_span(area);
    let full_rect = Rect::new(inner_x, area.y, inner_w, 1);
    let busy_style = Style::default().fg(dock.muted_fg).bg(dock.pill_bg);

    if is_session_resuming(fore_rsi_sidebar, ctrl.session_dir.as_ref()) {
        hits.sidebar_resume = area;
        render_dock_pill(
            buffer,
            full_rect,
            if is_zh {
                "↻ 恢复中…"
            } else {
                "↻ Resuming…"
            },
            busy_style,
            None,
            true,
        );
        return;
    }
    if let Some(finishing) = ctrl
        .stopping_status
        .or_else(|| session_stopping_mode(fore_rsi_sidebar, ctrl.session_dir.as_ref()))
    {
        let label = match (finishing, is_zh) {
            (true, true) => "↻ 终止中…",
            (true, false) => "↻ Terminating…",
            (false, true) => "↻ 暂停中…",
            (false, false) => "↻ Pausing…",
        };
        render_dock_pill(buffer, full_rect, label, busy_style, None, true);
        return;
    }

    let left_btn = if ctrl.can_resume {
        Some((
            if is_zh {
                "▶ 恢复运行"
            } else {
                "▶ Resume"
            },
            if is_zh { "▶ 恢复" } else { "▶ Run" },
            Style::default()
                .fg(dock.resume_fg)
                .bg(dock.resume_bg)
                .add_modifier(Modifier::BOLD),
            Some(
                Style::default()
                    .fg(dock.resume_icon_fg)
                    .bg(dock.resume_bg)
                    .add_modifier(Modifier::BOLD),
            ),
            true,
        ))
    } else if ctrl.can_pause {
        Some((
            if is_zh { "‖ 暂停" } else { "‖ Pause" },
            if is_zh { "‖暂停" } else { "‖Pause" },
            Style::default().fg(dock.pill_fg).bg(dock.pill_bg),
            Some(
                Style::default()
                    .fg(dock.pause_icon_fg)
                    .bg(dock.pill_bg)
                    .add_modifier(Modifier::BOLD),
            ),
            false,
        ))
    } else {
        None
    };

    let confirming =
        ctrl.can_finish && is_confirming_finish(fore_rsi_sidebar, ctrl.session_dir.as_ref());
    let right_btn = ctrl.can_finish.then(|| {
        let (r_full, r_short) = if is_zh {
            ("■ 终止", "■ 终止")
        } else {
            ("■ Terminate", "■ Stop")
        };
        let (c_full, c_short) = if is_zh {
            ("■ 确认终止", "■ 确认")
        } else {
            ("■ Confirm", "■ Sure?")
        };
        let (text_style, icon_style) = if confirming {
            (
                Style::default()
                    .fg(dock.confirm_fg)
                    .bg(dock.confirm_bg)
                    .add_modifier(Modifier::BOLD),
                None,
            )
        } else {
            (
                Style::default().fg(dock.pill_fg).bg(dock.pill_bg),
                Some(
                    Style::default()
                        .fg(dock.finish_icon_fg)
                        .bg(dock.pill_bg)
                        .add_modifier(Modifier::BOLD),
                ),
            )
        };
        (r_full, r_short, c_full, c_short, text_style, icon_style)
    });

    match (left_btn, right_btn) {
        (Some((l_full, _, st, ic, is_resume)), None) => {
            if is_resume {
                hits.sidebar_resume = area;
            } else {
                hits.sidebar_pause = area;
            }
            render_dock_pill(buffer, full_rect, l_full, st, ic, true);
        }
        (None, Some((r_full, _, c_full, _, st, ic))) => {
            hits.sidebar_finish = area;
            render_dock_pill(
                buffer,
                full_rect,
                if confirming { c_full } else { r_full },
                st,
                ic,
                true,
            );
        }
        (
            Some((l_full, l_short, l_st, l_ic, is_resume)),
            Some((r_full, r_short, c_full, c_short, r_st, r_ic)),
        ) => {
            let candidates = [
                (l_full, r_full, c_full),
                (l_full, r_short, c_full),
                (l_full, r_short, c_short),
                (l_short, r_short, c_short),
            ];
            let (l_raw, r_norm, r_conf) = candidates
                .iter()
                .copied()
                .find(|&(cl, crn, crc)| {
                    inner_w
                        >= display_width(cl)
                            .saturating_add(display_width(crn).max(display_width(crc)))
                            .saturating_add(5)
                })
                .unwrap_or(candidates[3]);
            let r_raw = if confirming { r_conf } else { r_norm };
            let (ltw, rtw) = (display_width(l_raw), display_width(r_raw));
            let (lmin, rmin) = (ltw.saturating_add(2), rtw.saturating_add(2));
            let gap = if inner_w >= 30 && lmin.saturating_add(rmin).saturating_add(2) <= inner_w {
                2
            } else {
                1
            };
            let avail = inner_w.saturating_sub(gap);
            let (lw, rw) = if lmin.saturating_add(rmin) <= avail {
                let (hl, hr) = (avail / 2, avail.saturating_sub(avail / 2));
                if lmin <= hl && rmin <= hr {
                    (hl, hr)
                } else if rmin > hr {
                    (avail.saturating_sub(rmin), rmin)
                } else {
                    (lmin, avail.saturating_sub(lmin))
                }
            } else if ltw.saturating_add(rtw) <= avail {
                let extra = avail.saturating_sub(ltw.saturating_add(rtw));
                (
                    ltw.saturating_add(extra / 2),
                    rtw.saturating_add(extra - extra / 2),
                )
            } else {
                (avail / 2, avail.saturating_sub(avail / 2))
            };
            let l_rect = Rect::new(inner_x, area.y, lw, 1);
            render_dock_pill(buffer, l_rect, l_raw, l_st, l_ic, true);
            let rx = l_rect.right().saturating_add(gap);
            if rw > 0 && rx < area.right() {
                render_dock_pill(
                    buffer,
                    Rect::new(rx, area.y, rw.min(area.right() - rx), 1),
                    r_raw,
                    r_st,
                    r_ic,
                    true,
                );
                hits.sidebar_finish = Rect::new(rx, area.y, area.right().saturating_sub(rx), 1);
            }
            let l_hit = Rect::new(area.x, area.y, l_rect.right().saturating_sub(area.x), 1);
            if is_resume {
                hits.sidebar_resume = l_hit;
            } else {
                hits.sidebar_pause = l_hit;
            }
        }
        (None, None) => {}
    }
}
