// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright contributors to the Herdr and ForeRSI projects

//! ForeRSI UI language state, Python sidebar model accessors, and atomic runtime control IPC.

use std::{
    borrow::Cow,
    collections::HashSet,
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};

use crate::protocol::{ClientShellPane, ClientShellSnapshot, ForeRsiSidebarModel};

pub(super) const VIEW_TOKEN: &str = "forersi_view";
const ENTRY_TOKEN: &str = "forersi_entry";
const GROUP_TOKEN: &str = "forersi_group";
const MEMBER_TOKEN: &str = "forersi_member";

const UI_LANGUAGE_CACHE_TTL: Duration = Duration::from_millis(500);
const RESUME_OPTIMISTIC_TTL: Duration = Duration::from_secs(6);
const CONFIRM_FINISH_TTL: Duration = Duration::from_secs(4);
const VIEW_SWITCH_OPTIMISTIC_TTL: Duration = Duration::from_millis(2500);

static NEXT_ATOMIC_WRITE_TEMP: AtomicU64 = AtomicU64::new(1);

thread_local! {
    static UI_LANGUAGE_CACHE: std::cell::Cell<Option<(Instant, bool)>> =
        const { std::cell::Cell::new(None) };
    #[cfg(test)]
    static TEST_UI_LANGUAGE_PATH: std::cell::RefCell<Option<std::path::PathBuf>> =
        const { std::cell::RefCell::new(None) };
}

struct Expiring<T>(Option<(T, Instant)>);

impl<T> Default for Expiring<T> {
    fn default() -> Self {
        Self(None)
    }
}

impl<T> Expiring<T> {
    fn set(&mut self, value: T, ttl: Duration) {
        self.0 = Some((value, Instant::now() + ttl));
    }
    fn clear(&mut self) {
        self.0 = None;
    }
    fn deadline(&self) -> Option<Instant> {
        self.0.as_ref().map(|(_, until)| *until)
    }
    fn expire(&mut self, now: Instant) -> bool {
        if self.0.as_ref().is_some_and(|(_, until)| now >= *until) {
            self.0 = None;
            true
        } else {
            false
        }
    }
    fn active(&mut self) -> Option<&T> {
        if self
            .0
            .as_ref()
            .is_some_and(|(_, until)| Instant::now() >= *until)
        {
            self.0 = None;
        }
        self.0.as_ref().map(|(value, _)| value)
    }
}

/// Per-client-shell optimistic control badges while awaiting Python confirmation.
#[derive(Default)]
pub(super) struct ForeRsiControlsState {
    resuming_session: Expiring<String>,
    resuming_alert: Expiring<(String, String)>,
    stopping_session: Expiring<(String, bool)>,
    confirm_finish_session: Expiring<String>,
    optimistic_viewed_inner: Expiring<(String, String)>,
}

#[derive(Clone)]
pub(in crate::client::shell) struct ForeRsiControlBar<'a> {
    pub(in crate::client::shell) session_dir: Cow<'a, str>,
    pub(in crate::client::shell) can_resume: bool,
    pub(in crate::client::shell) can_pause: bool,
    pub(in crate::client::shell) can_finish: bool,
    pub(in crate::client::shell) stopping_status: Option<bool>,
}

pub(super) fn sidebar_model(snapshot: &ClientShellSnapshot) -> Option<&ForeRsiSidebarModel> {
    snapshot.fore_rsi_sidebar.as_ref()
}

pub(super) fn token<'a>(tokens: &'a [(String, String)], key: &str) -> Option<&'a str> {
    tokens
        .iter()
        .find(|(name, _)| name == key)
        .map(|(_, value)| value.as_str())
}

pub(in crate::client::shell) fn ui_language_is_chinese() -> bool {
    let Some(path) = ui_language_path() else {
        return false;
    };
    let now = Instant::now();
    if let Some((checked_at, is_zh)) = UI_LANGUAGE_CACHE.with(|cache| cache.get()) {
        if now.saturating_duration_since(checked_at) < UI_LANGUAGE_CACHE_TTL {
            return is_zh;
        }
    }
    let is_zh = std::fs::read(path).is_ok_and(|value| value.trim_ascii() == b"zh");
    UI_LANGUAGE_CACHE.with(|cache| cache.set(Some((now, is_zh))));
    is_zh
}

fn write_private_file_atomically(
    path: &std::path::Path,
    temp_prefix: &str,
    payload: &[u8],
) -> std::io::Result<()> {
    use std::io::Write as _;
    let parent = path.parent().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "target path has no parent directory",
        )
    })?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt as _;
        let mut builder = std::fs::DirBuilder::new();
        builder.recursive(true).mode(0o700);
        builder.create(parent)?;
    }
    #[cfg(not(unix))]
    std::fs::create_dir_all(parent)?;
    let seq = NEXT_ATOMIC_WRITE_TEMP.fetch_add(1, Ordering::Relaxed);
    let temp_path = parent.join(format!("{temp_prefix}.tmp-{}-{seq}", std::process::id()));
    let res = (|| -> std::io::Result<()> {
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            opts.mode(0o600);
        }
        let mut file = opts.open(&temp_path)?;
        file.write_all(payload)?;
        file.flush()?;
        drop(file);
        crate::platform::replace_file(&temp_path, path)
    })();
    if res.is_err() {
        let _ = std::fs::remove_file(&temp_path);
    }
    res
}

pub(in crate::client::shell) fn toggle_ui_language() -> std::io::Result<bool> {
    let path = ui_language_path().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "ui-language path is not configured",
        )
    })?;
    let next_is_zh = !std::fs::read(&path).is_ok_and(|value| value.trim_ascii() == b"zh");
    write_private_file_atomically(
        &path,
        ".ui-language",
        if next_is_zh { b"zh\n" } else { b"en\n" },
    )?;
    UI_LANGUAGE_CACHE.with(|cache| cache.set(Some((Instant::now(), next_is_zh))));
    Ok(next_is_zh)
}

pub(in crate::client::shell) fn has_workflow_agent_panes(snapshot: &ClientShellSnapshot) -> bool {
    if let Some(model) = sidebar_model(snapshot) {
        return model.has_agent_panes;
    }
    snapshot.panes.iter().any(|pane| {
        token(&pane.tokens, GROUP_TOKEN).is_some() || token(&pane.tokens, MEMBER_TOKEN).is_some()
    })
}

pub(in crate::client::shell) fn has_active_workflow_agents(snapshot: &ClientShellSnapshot) -> bool {
    sidebar_model(snapshot).is_some_and(|model| model.has_active_agents)
}

pub(in crate::client::shell) fn session_controls<'a>(
    state: &mut super::ForeRsiSidebarState,
    snapshot: &'a ClientShellSnapshot,
) -> Option<ForeRsiControlBar<'a>> {
    let model = sidebar_model(snapshot)?;
    if model
        .global_alert
        .as_ref()
        .is_none_or(|alert| alert.kind.is_empty())
    {
        clear_resuming_alert(state);
    }
    let controls = model.controls.as_ref()?;
    let session_dir = if !model.session_dir.is_empty() {
        model.session_dir.as_str()
    } else if !model.root_session_dir.is_empty() {
        model.root_session_dir.as_str()
    } else {
        return None;
    };
    let (can_resume, can_pause, can_finish, stopping_status) = (
        controls.can_resume,
        controls.can_pause,
        controls.can_finish,
        controls.stopping_is_finish,
    );
    if !can_resume {
        state.controls.resuming_session.clear();
    }
    if stopping_status.is_none()
        && ((!can_pause && !can_finish)
            || (can_resume
                && state
                    .controls
                    .stopping_session
                    .0
                    .as_ref()
                    .is_some_and(|((_, finish), _)| !*finish)))
    {
        state.controls.stopping_session.clear();
    }
    if !can_finish {
        state.controls.confirm_finish_session.clear();
    }
    if !can_resume && !can_pause && !can_finish && stopping_status.is_none() {
        return None;
    }
    Some(ForeRsiControlBar {
        session_dir: Cow::Borrowed(session_dir),
        can_resume,
        can_pause,
        can_finish,
        stopping_status,
    })
}

pub(in crate::client::shell) fn resumable_session_dir<'a>(
    state: &mut super::ForeRsiSidebarState,
    snapshot: &'a ClientShellSnapshot,
) -> Option<Cow<'a, str>> {
    session_controls(state, snapshot)
        .filter(|ctrl| ctrl.can_resume)
        .map(|ctrl| ctrl.session_dir)
}

pub(super) fn write_runtime_request(
    session_dir: &str,
    filename: &str,
    payload: &[u8],
) -> std::io::Result<()> {
    let target_path = std::path::Path::new(session_dir)
        .join("runtime")
        .join(filename);
    write_private_file_atomically(&target_path, filename, payload)
}

pub(in crate::client::shell) fn request_workflow_resume(
    state: &mut super::ForeRsiSidebarState,
    session_dir: &str,
) -> std::io::Result<()> {
    write_runtime_request(session_dir, ".resume-request", b"resume\n")?;
    state.controls.confirm_finish_session.clear();
    state
        .controls
        .resuming_session
        .set(session_dir.to_owned(), RESUME_OPTIMISTIC_TTL);
    Ok(())
}

pub(in crate::client::shell) fn request_workflow_stop(
    state: &mut super::ForeRsiSidebarState,
    session_dir: &str,
    finish: bool,
) -> std::io::Result<()> {
    write_runtime_request(
        session_dir,
        ".stop-request",
        if finish { b"finish\n" } else { b"pause\n" },
    )?;
    state.controls.confirm_finish_session.clear();
    state
        .controls
        .stopping_session
        .set((session_dir.to_owned(), finish), RESUME_OPTIMISTIC_TTL);
    Ok(())
}

pub(in crate::client::shell) fn arm_or_confirm_workflow_finish(
    state: &mut super::ForeRsiSidebarState,
    session_dir: &str,
) -> bool {
    if state
        .controls
        .confirm_finish_session
        .active()
        .is_some_and(|dir| dir == session_dir)
    {
        state.controls.confirm_finish_session.clear();
        return true;
    }
    state
        .controls
        .confirm_finish_session
        .set(session_dir.to_owned(), CONFIRM_FINISH_TTL);
    false
}

pub(super) fn is_session_resuming(
    state: &mut super::ForeRsiSidebarState,
    session_dir: &str,
) -> bool {
    state
        .controls
        .resuming_session
        .active()
        .is_some_and(|dir| dir == session_dir)
}

pub(super) fn session_stopping_mode(
    state: &mut super::ForeRsiSidebarState,
    session_dir: &str,
) -> Option<bool> {
    state
        .controls
        .stopping_session
        .active()
        .and_then(|(dir, finish)| (dir == session_dir).then_some(*finish))
}

pub(super) fn is_confirming_finish(
    state: &mut super::ForeRsiSidebarState,
    session_dir: &str,
) -> bool {
    state
        .controls
        .confirm_finish_session
        .active()
        .is_some_and(|dir| dir == session_dir)
}

pub(in crate::client::shell) fn active_alert_kind_token(
    snapshot: &ClientShellSnapshot,
) -> Option<&str> {
    sidebar_model(snapshot)?
        .global_alert
        .as_ref()
        .map(|alert| alert.kind.as_str())
        .filter(|kind| !kind.is_empty())
}

pub(super) fn clear_resuming_alert(state: &mut super::ForeRsiSidebarState) {
    state.controls.resuming_alert.clear();
}

pub(super) fn is_alert_resuming(
    state: &mut super::ForeRsiSidebarState,
    root_session_dir: &str,
    current_alert_kind: Option<&str>,
) -> bool {
    let Some(expected_kind) = current_alert_kind.filter(|value| !value.is_empty()) else {
        clear_resuming_alert(state);
        return false;
    };
    state
        .controls
        .resuming_alert
        .active()
        .is_some_and(|(dir, kind)| dir == root_session_dir && kind == expected_kind)
}

pub(in crate::client::shell) fn next_optimistic_deadline(
    state: &super::ForeRsiSidebarState,
) -> Option<Instant> {
    [
        state.controls.resuming_session.deadline(),
        state.controls.resuming_alert.deadline(),
        state.controls.stopping_session.deadline(),
        state.controls.confirm_finish_session.deadline(),
        state.controls.optimistic_viewed_inner.deadline(),
    ]
    .into_iter()
    .flatten()
    .min()
}

pub(in crate::client::shell) fn expire_optimistic_deadlines(
    state: &mut super::ForeRsiSidebarState,
    now: Instant,
) -> bool {
    let c = &mut state.controls;
    c.resuming_session.expire(now)
        | c.resuming_alert.expire(now)
        | c.stopping_session.expire(now)
        | c.confirm_finish_session.expire(now)
        | c.optimistic_viewed_inner.expire(now)
}

pub(super) fn root_session_dir_for<'a>(
    state: &mut super::ForeRsiSidebarState,
    snapshot: &'a ClientShellSnapshot,
) -> Option<Cow<'a, str>> {
    root_session_dir_for_readonly(state, snapshot)
}

pub(super) fn root_session_dir_for_readonly<'a>(
    _state: &super::ForeRsiSidebarState,
    snapshot: &'a ClientShellSnapshot,
) -> Option<Cow<'a, str>> {
    let model = sidebar_model(snapshot)?;
    let raw = if !model.root_session_dir.is_empty() {
        model.root_session_dir.as_str()
    } else if !model.session_dir.is_empty() {
        model.session_dir.as_str()
    } else {
        return None;
    };
    Some(Cow::Borrowed(raw))
}

pub(super) fn effective_viewed_inner_session(
    state: &mut super::ForeRsiSidebarState,
    snapshot: &ClientShellSnapshot,
) -> Option<String> {
    let model = sidebar_model(snapshot)?;
    let reported = model.viewed_inner_session.as_str();
    let root_dir = root_session_dir_for_readonly(state, snapshot).unwrap_or(Cow::Borrowed(""));
    let optimistic = match state.controls.optimistic_viewed_inner.active().cloned() {
        Some((dir, target)) if dir == root_dir.as_ref() => {
            if target == reported {
                state.controls.optimistic_viewed_inner.clear();
                None
            } else {
                Some(target)
            }
        }
        Some(_) => {
            state.controls.optimistic_viewed_inner.clear();
            None
        }
        None => None,
    };
    let resolved = optimistic.unwrap_or_else(|| reported.to_owned());
    (!resolved.is_empty()).then_some(resolved)
}

pub(in crate::client::shell) fn budget_button_target<'a>(
    state: &mut super::ForeRsiSidebarState,
    snapshot: &'a ClientShellSnapshot,
) -> Option<(&'a str, Cow<'a, str>)> {
    let pane = progress_pane(snapshot)?;
    let root_dir = root_session_dir_for(state, snapshot)?;
    Some((pane.pane_id.as_str(), root_dir))
}

pub(in crate::client::shell) fn request_fore_rsi_open_budget(
    root_session_dir: &str,
) -> std::io::Result<()> {
    write_runtime_request(root_session_dir, ".view-request", b"open_budget\n")
}

pub(in crate::client::shell) fn request_fore_rsi_open_alert_detail(
    root_session_dir: &str,
) -> std::io::Result<()> {
    write_runtime_request(root_session_dir, ".view-request", b"open_alert_detail\n")
}

pub(in crate::client::shell) fn request_fore_rsi_resume_alert(
    state: &mut super::ForeRsiSidebarState,
    root_session_dir: &str,
    alert_kind: &str,
) -> std::io::Result<()> {
    write_runtime_request(root_session_dir, ".view-request", b"resume_alert\n")?;
    if !alert_kind.is_empty() {
        state.controls.resuming_alert.set(
            (root_session_dir.to_owned(), alert_kind.to_owned()),
            RESUME_OPTIMISTIC_TTL,
        );
    }
    Ok(())
}

pub(in crate::client::shell) fn request_fore_rsi_view_switch(
    state: &mut super::ForeRsiSidebarState,
    root_session_dir: &str,
    inner_session: Option<&str>,
) -> std::io::Result<()> {
    let payload = match inner_session {
        Some(name) if !name.is_empty() => format!("inner:{name}\n"),
        _ => "root\n".to_owned(),
    };
    write_runtime_request(root_session_dir, ".view-request", payload.as_bytes())?;
    state.controls.optimistic_viewed_inner.set(
        (
            root_session_dir.to_owned(),
            inner_session.unwrap_or("").to_owned(),
        ),
        VIEW_SWITCH_OPTIMISTIC_TTL,
    );
    Ok(())
}

pub(in crate::client::shell) fn is_inner_session_expanded(
    collapsed_groups: &HashSet<String>,
    name: &str,
    default_open: bool,
) -> bool {
    if default_open {
        !collapsed_groups.contains(&inner_closed_key(name))
    } else {
        collapsed_groups.contains(&inner_open_key(name))
    }
}

pub(in crate::client::shell) fn toggle_inner_session_expanded(
    collapsed_groups: &mut HashSet<String>,
    name: &str,
    default_open: bool,
) {
    let open = is_inner_session_expanded(collapsed_groups, name, default_open);
    collapsed_groups.remove(&inner_open_key(name));
    collapsed_groups.remove(&inner_closed_key(name));
    if open && default_open {
        collapsed_groups.insert(inner_closed_key(name));
    } else if !open && !default_open {
        collapsed_groups.insert(inner_open_key(name));
    }
}

pub(in crate::client::shell) fn expand_inner_session(
    collapsed_groups: &mut HashSet<String>,
    name: &str,
    default_open: bool,
) {
    collapsed_groups.remove(&inner_closed_key(name));
    if !default_open {
        collapsed_groups.insert(inner_open_key(name));
    }
}

pub(in crate::client::shell) fn progress_pane(
    snapshot: &ClientShellSnapshot,
) -> Option<&ClientShellPane> {
    if let Some(model) = sidebar_model(snapshot) {
        if !model.progress_pane_id.is_empty() {
            if let Some(pane) = snapshot
                .panes
                .iter()
                .find(|pane| pane.pane_id == model.progress_pane_id)
            {
                return Some(pane);
            }
        }
    }
    snapshot
        .panes
        .iter()
        .find(|pane| token(&pane.tokens, VIEW_TOKEN) == Some("progress"))
}

pub(in crate::client::shell) fn workflow_workspace_id(
    snapshot: &ClientShellSnapshot,
) -> Option<&str> {
    if let Some(pane) = progress_pane(snapshot) {
        return Some(pane.workspace_id.as_str());
    }
    if let Some(model) = sidebar_model(snapshot) {
        for group in &model.groups {
            for member in &group.members {
                if let Some(pane) = snapshot
                    .panes
                    .iter()
                    .find(|pane| pane.pane_id == member.pane_id)
                {
                    return Some(pane.workspace_id.as_str());
                }
            }
        }
    }
    snapshot
        .workspaces
        .iter()
        .find(|w| token(&w.tokens, ENTRY_TOKEN).is_some())
        .map(|w| w.workspace_id.as_str())
        .or_else(|| {
            snapshot
                .panes
                .iter()
                .find(|p| {
                    token(&p.tokens, GROUP_TOKEN).is_some()
                        || token(&p.tokens, MEMBER_TOKEN).is_some()
                })
                .map(|p| p.workspace_id.as_str())
        })
}

fn inner_open_key(name: &str) -> String {
    format!("forersi:inner:open:{name}")
}

fn inner_closed_key(name: &str) -> String {
    format!("forersi:inner:closed:{name}")
}

fn ui_language_path() -> Option<std::path::PathBuf> {
    #[cfg(test)]
    {
        TEST_UI_LANGUAGE_PATH.with(|slot| slot.borrow().clone())
    }
    #[cfg(not(test))]
    {
        Some(crate::config::config_dir().join("ui-language"))
    }
}

#[cfg(test)]
pub(in crate::client::shell) fn with_test_ui_language_path<T>(
    path: &std::path::Path,
    run: impl FnOnce() -> T,
) -> T {
    struct ResetGuard(Option<std::path::PathBuf>);
    impl Drop for ResetGuard {
        fn drop(&mut self) {
            TEST_UI_LANGUAGE_PATH.with(|slot| *slot.borrow_mut() = self.0.take());
            UI_LANGUAGE_CACHE.with(|cache| cache.set(None));
        }
    }
    let previous = TEST_UI_LANGUAGE_PATH.with(|slot| slot.borrow_mut().replace(path.to_path_buf()));
    UI_LANGUAGE_CACHE.with(|cache| cache.set(None));
    let _guard = ResetGuard(previous);
    run()
}
