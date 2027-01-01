use crate::client::shell::tests::*;

#[test]
fn host_appearance_prefers_explicit_reports_over_background_inference() {
    let mut state = ClientShellState::new(ClientShellConfig::from_config(&Config::default()));
    state.config.theme_runtime.auto_switch = true;

    let light = crate::app::client_palette_for_appearance(
        &state.config.theme_runtime,
        crate::host_term::theme::HostAppearance::Light,
    );
    let dark = crate::app::client_palette_for_appearance(
        &state.config.theme_runtime,
        crate::host_term::theme::HostAppearance::Dark,
    );

    let inferred = state.handle_raw_events(vec![RawInputEvent::HostDefaultColor {
        kind: crate::host_term::theme::DefaultColorKind::Background,
        color: crate::host_term::theme::RgbColor {
            r: 255,
            g: 255,
            b: 255,
        },
    }]);
    assert!(inferred.repaint);
    assert!(matches!(
        inferred.requests.as_slice(),
        [ClientMessage::ClientShellHostTheme {
            update: crate::protocol::ClientHostThemeUpdate::DefaultColor {
                kind: crate::protocol::ClientHostDefaultColorKind::Background,
                ..
            }
        }]
    ));
    assert_eq!(
        state.host_appearance,
        Some(crate::host_term::theme::HostAppearance::Light)
    );
    assert!(!state.host_appearance_explicit);
    assert_eq!(state.config.palette, light);

    let explicit = state.handle_raw_events(vec![RawInputEvent::HostColorSchemeChanged(
        crate::host_term::theme::HostAppearance::Dark,
    )]);
    assert!(explicit.repaint);
    assert!(explicit.query_host_theme);
    assert!(matches!(
        explicit.requests.as_slice(),
        [ClientMessage::ClientShellHostTheme {
            update: crate::protocol::ClientHostThemeUpdate::Appearance(
                crate::protocol::ClientHostAppearance::Dark
            )
        }]
    ));
    assert_eq!(
        state.host_appearance,
        Some(crate::host_term::theme::HostAppearance::Dark)
    );
    assert!(state.host_appearance_explicit);
    assert_eq!(state.config.palette, dark);

    let ignored = state.handle_raw_events(vec![RawInputEvent::HostDefaultColor {
        kind: crate::host_term::theme::DefaultColorKind::Background,
        color: crate::host_term::theme::RgbColor {
            r: 255,
            g: 255,
            b: 255,
        },
    }]);
    assert!(!ignored.repaint);
    assert_eq!(ignored.requests.len(), 1);
    assert_eq!(
        state.host_appearance,
        Some(crate::host_term::theme::HostAppearance::Dark)
    );
    assert_eq!(state.config.palette, dark);
}

#[test]
fn full_host_palette_response_is_sent_as_one_theme_update() {
    use std::fmt::Write as _;

    let mut state = ClientShellState::new(ClientShellConfig::from_config(&Config::default()));
    let mut responses = String::new();
    for index in 0..=u8::MAX {
        let _ = write!(responses, "\x1b]4;{index};rgb:1111/2222/3333\x1b\\");
    }

    let outcome = state.handle_input_bytes(responses.as_bytes());

    let [ClientMessage::ClientShellHostTheme {
        update: crate::protocol::ClientHostThemeUpdate::PaletteColors(colors),
    }] = outcome.requests.as_slice()
    else {
        panic!(
            "expected one batched palette update, got {} requests",
            outcome.requests.len()
        );
    };
    assert_eq!(colors.len(), 256);
    assert_eq!(
        colors.iter().map(|(index, _)| *index).collect::<Vec<_>>(),
        (0..=u8::MAX).collect::<Vec<_>>()
    );
}

#[test]
fn modal_paste_shortcut_modifiers_are_platform_specific() {
    let key = |code, modifiers| crate::input::TerminalKey::new(code, modifiers);
    for macos in [false, true] {
        assert!(
            !crate::client::shell::input_handling::is_modal_paste_shortcut_for_platform(
                &key(
                    KeyCode::Char('v'),
                    KeyModifiers::CONTROL | KeyModifiers::ALT
                ),
                macos
            )
        );
    }

    assert!(
        crate::client::shell::input_handling::is_modal_paste_shortcut_for_platform(
            &key(KeyCode::Char('v'), KeyModifiers::CONTROL),
            false
        )
    );
    assert!(
        crate::client::shell::input_handling::is_modal_paste_shortcut_for_platform(
            &key(
                KeyCode::Char('V'),
                KeyModifiers::CONTROL | KeyModifiers::SHIFT
            ),
            false
        )
    );
    assert!(
        !crate::client::shell::input_handling::is_modal_paste_shortcut_for_platform(
            &key(KeyCode::Char('v'), KeyModifiers::SUPER),
            false
        )
    );
    assert!(
        crate::client::shell::input_handling::is_modal_paste_shortcut_for_platform(
            &key(KeyCode::Char('v'), KeyModifiers::CONTROL),
            true
        )
    );
    assert!(
        crate::client::shell::input_handling::is_modal_paste_shortcut_for_platform(
            &key(KeyCode::Char('v'), KeyModifiers::SUPER),
            true
        )
    );
    assert!(
        !crate::client::shell::input_handling::is_modal_paste_shortcut_for_platform(
            &key(KeyCode::Char('v'), KeyModifiers::ALT),
            true
        )
    );
}

#[test]
fn modal_paste_inserts_clipboard_text_through_overlay_text_path() {
    let mut state = ClientShellState::new(ClientShellConfig::from_config(&Config::default()));
    state.overlay = Some(ClientShellOverlay::Rename(ClientRenameOverlay {
        title: "rename pane",
        input: TextEditor::new("replace me", true),
        target: ClientRenameTarget::Pane {
            pane_id: "pane_1".into(),
        },
    }));
    let mut outcome = ClientShellInput::default();
    let key = crate::input::TerminalKey::new(KeyCode::Char('v'), KeyModifiers::CONTROL);

    assert!(
        state.handle_modal_paste_shortcut_with(&key, &mut outcome, || {
            Some("feature/pasted".into())
        })
    );
    assert!(outcome.repaint);
    assert!(matches!(
        state.overlay,
        Some(ClientShellOverlay::Rename(ClientRenameOverlay { ref input, .. }))
            if input.as_str() == "feature/pasted"
    ));
}

#[test]
fn client_shell_graphics_follow_final_shell_origin_and_local_overlay_visibility() {
    let mut state = ClientShellState::new(ClientShellConfig::from_config(&Config::default()));
    state.set_snapshot(Box::new(snapshot()));
    let mut pane_surface = surface();
    let key = crate::protocol::SurfaceGraphicsAssetKey {
        source: crate::protocol::SurfaceGraphicsSource::Terminal {
            target: crate::protocol::SurfaceGraphicsTarget::Pane {
                pane_id: "pane_1".into(),
            },
            image_id: 1,
        },
        image_width: 1,
        image_height: 1,
        format: crate::protocol::SurfaceGraphicsFormat::Rgba,
        data_len: 4,
        data_fingerprint: 17,
    };
    pane_surface.graphics = crate::protocol::SurfaceGraphicsScene {
        assets: vec![crate::protocol::SurfaceGraphicsAsset {
            key: key.clone(),
            data: vec![1, 2, 3, 4],
        }],
        placements: vec![crate::protocol::SurfaceGraphicsPlacement {
            asset: key,
            logical_placement_id: 1,
            x: 0,
            y: 0,
            cols: 1,
            rows: 1,
            source_x: 0,
            source_y: 0,
            source_width: 1,
            source_height: 1,
            x_offset: 0,
            y_offset: 0,
            z: 0,
            scrollback_offset: 0,
        }],
        retained_assets: Vec::new(),
    };
    state.set_pane_surface(pane_surface);

    let visible = state.compose(106, 20).expect("visible graphics frame");
    let visible = visible.graphics.clone().into_inline_bytes();
    let visible = String::from_utf8_lossy(&visible);
    assert!(visible.contains("a=t,t=d"));
    assert!(visible.contains("\u{1b}[2;27H"));

    state.overlay = Some(ClientShellOverlay::ConfirmClose(
        ClientConfirmCloseOverlay {
            workspace_id: "ws_1".into(),
            close_group: false,
            tab_target: None,
            title: "close".into(),
            detail: "confirm".into(),
        },
    ));
    let uncovered = state.compose(106, 20).expect("overlay frame");
    assert!(
        !String::from_utf8_lossy(&uncovered.graphics.clone().into_inline_bytes()).contains("a=d")
    );
    assert!(
        String::from_utf8_lossy(&uncovered.graphics.clone().into_inline_bytes()).contains("a=p")
    );

    state.overlay = None;
    let restored = state.compose(106, 20).expect("restored graphics frame");
    let restored = restored.graphics.clone().into_inline_bytes();
    let restored = String::from_utf8_lossy(&restored);
    assert!(restored.contains("a=p"));
    assert!(!restored.contains("a=t,t=d"));
}

#[test]
fn delayed_link_fallback_does_not_replay_against_changed_geometry() {
    for url in [
        None,
        Some("https://example.test"),
        Some("file:///C:/Code/note.md"),
    ] {
        for changed in 0..4 {
            let mut state =
                ClientShellState::new(ClientShellConfig::from_config(&Config::default()));
            state.set_snapshot(Box::new(snapshot()));
            state.set_pane_surface(surface());
            state.compose(106, 20).expect("pane frame");
            let pane = state.hits.panes[0].clone();
            let down = MouseEvent {
                kind: MouseEventKind::Down(MouseButton::Left),
                column: pane.inner_rect.x + 2,
                row: pane.inner_rect.y + 1,
                modifiers: KeyModifiers::CONTROL,
            };
            let activate = state.handle_raw_events(vec![RawInputEvent::Mouse(down)]);
            let [ClientShellAction::Endpoint { request, .. }] = &activate.actions[..] else {
                panic!("expected link activation request");
            };
            match changed {
                0 => state.hits.panes[0].inner_rect.x += 1,
                1 => state.mode = ClientShellMode::Navigate,
                2 => state.config.mouse_capture = false,
                _ => {
                    state.overlay = Some(ClientShellOverlay::Help(ClientHelpOverlay {
                        query: TextEditor::default(),
                        search_focused: false,
                        scroll: 0,
                    }))
                }
            }
            let (_, actions) = state.handle_endpoint_result(
                "boot-1",
                &request.id,
                Ok(crate::api::types::ResponseResult::PaneLinkActivated {
                    url: url.map(str::to_owned),
                    handled: false,
                }),
            );
            assert!(
                actions.is_empty(),
                "late replies must not replay or open links"
            );
            assert!(state.url_click_consumes_until_up);
        }
    }
}

#[test]
fn invalid_experimental_reload_keeps_input_source_preference() {
    let mut shell = ClientShellConfig::from_config(&Config::default());
    shell.switch_ascii_input_source_in_prefix = true;
    let config = Config::default();
    shell.apply_live_config(&config, &[], &["experimental".to_owned()]);
    assert!(shell.switch_ascii_input_source_in_prefix);
    shell.apply_live_config(&config, &[], &[]);
    assert!(!shell.switch_ascii_input_source_in_prefix);
}

fn pane_key_events(
    outcome: &ClientShellInput,
) -> Vec<(
    crate::protocol::ClientKeyCode,
    crate::protocol::ClientKeyKind,
)> {
    outcome
        .requests
        .iter()
        .filter_map(|request| match request {
            ClientMessage::ClientShellPaneInput { events, .. } => Some(events),
            _ => None,
        })
        .flatten()
        .filter_map(|event| match event {
            ClientPaneInputEvent::Key { code, kind, .. } => Some((code.clone(), *kind)),
            _ => None,
        })
        .collect()
}

#[test]
fn text_press_release_survives_shift_released_first_and_never_becomes_a_repeat() {
    use crate::protocol::{ClientKeyCode, ClientKeyKind};

    let mut state = ClientShellState::new(ClientShellConfig::from_config(&Config::default()));
    state.set_host_reports_key_releases(true);
    state.set_snapshot(Box::new(snapshot()));
    state.set_pane_surface(surface());

    // Shift+A arrives as text; Shift is let go before A, so the release names
    // plain `a` with no shifted alternate.
    let press = state.handle_input_bytes(b"A");
    assert_eq!(
        pane_key_events(&press),
        [(ClientKeyCode::Char('A'), ClientKeyKind::Press)]
    );
    let release = state.handle_input_bytes(b"\x1b[97;1:3u");
    assert_eq!(
        pane_key_events(&release),
        [(ClientKeyCode::Char('a'), ClientKeyKind::Release)]
    );

    // A text press whose release never arrived must not turn the next press
    // into a repeat routed to the old target.
    let _ = state.handle_input_bytes(b"%");
    let again = state.handle_input_bytes(b"%");
    assert_eq!(
        pane_key_events(&again),
        [(ClientKeyCode::Char('%'), ClientKeyKind::Press)]
    );
}

#[test]
fn raw_backspace_follows_the_host_tty_erase_character() {
    use crate::protocol::{ClientKeyCode, ClientKeyKind};

    // #3244: MobaXterm sends 0x08 for Backspace and its tty says erase is ^H.
    for (erase, plain, alt) in [
        (
            Some(0x08),
            ClientKeyCode::Backspace,
            ClientKeyCode::Backspace,
        ),
        (
            Some(0x7f),
            ClientKeyCode::Char('h'),
            ClientKeyCode::Char('h'),
        ),
        (None, ClientKeyCode::Char('h'), ClientKeyCode::Char('h')),
    ] {
        let mut state = ClientShellState::new(ClientShellConfig::from_config(&Config::default()));
        state.set_host_erase_byte(erase);
        state.set_snapshot(Box::new(snapshot()));
        state.set_pane_surface(surface());

        let press = state.handle_input_bytes(b"\x08");
        assert_eq!(
            pane_key_events(&press),
            [(plain.clone(), ClientKeyKind::Press)],
            "erase {erase:?}"
        );
        let alt_press = state.handle_input_bytes(b"\x1b\x08");
        assert_eq!(
            pane_key_events(&alt_press),
            [(alt, ClientKeyKind::Press)],
            "alt, erase {erase:?}"
        );
    }
}

#[test]
fn shifted_punctuation_release_after_shift_reaches_the_pane() {
    use crate::protocol::{ClientKeyCode, ClientKeyKind};

    let mut state = ClientShellState::new(ClientShellConfig::from_config(&Config::default()));
    state.set_host_reports_key_releases(true);
    state.set_snapshot(Box::new(snapshot()));
    state.set_pane_surface(surface());

    // "?" arrives as text; with Shift let go first the release names only the
    // unshifted key, which no layout-free rule can relate to "?".
    let _ = state.handle_input_bytes(b"?");
    let release = state.handle_input_bytes(b"\x1b[47;1:3u");
    assert_eq!(
        pane_key_events(&release),
        [(ClientKeyCode::Char('/'), ClientKeyKind::Release)]
    );
    // Nothing is left to be released later as a stale "?".
    let blur = state.handle_input_bytes(b"\x1b[O");
    assert!(pane_key_events(&blur).is_empty());

    // With two text keys held the release is ambiguous and nothing is taken.
    let _ = state.handle_input_bytes(b"?");
    let _ = state.handle_input_bytes(b"!");
    let ambiguous = state.handle_input_bytes(b"\x1b[47;1:3u");
    assert!(pane_key_events(&ambiguous).is_empty());
}

#[test]
fn held_key_reports_keep_their_release_around_ime_commits_and_focus_loss() {
    use crate::protocol::{ClientKeyCode, ClientKeyKind};

    let new_state = || {
        let mut state = ClientShellState::new(ClientShellConfig::from_config(&Config::default()));
        state.set_host_reports_key_releases(true);
        state.set_snapshot(Box::new(snapshot()));
        state.set_pane_surface(surface());
        state
    };

    // A key report carrying its text (report-all host) is a real held key:
    // losing focus releases it.
    let mut state = new_state();
    let _ = state.handle_input_bytes(b"\x1b[97;;97u");
    let blur = state.handle_input_bytes(b"\x1b[O");
    assert_eq!(
        pane_key_events(&blur),
        [(ClientKeyCode::Char('a'), ClientKeyKind::Release)]
    );

    // Many IME commits while a key is held never displace that key: its
    // release still reaches the pane as the held key.
    let mut state = new_state();
    let _ = state.handle_input_bytes(b"\x1b[120;;120u");
    for ch in
        "\u{65e5}\u{672c}\u{8a9e}\u{d55c}\u{ad6d}\u{c5b4}\u{4e2d}\u{6587}\u{3042}\u{3044}\u{3046}"
            .chars()
    {
        let _ = state.handle_input_bytes(ch.to_string().as_bytes());
    }
    let release = state.handle_input_bytes(b"\x1b[120;1:3u");
    assert_eq!(
        pane_key_events(&release),
        [(ClientKeyCode::Char('x'), ClientKeyKind::Release)]
    );
}

#[test]
fn non_latin_ctrl_chord_release_matches_after_ctrl_is_let_go() {
    use crate::protocol::{ClientKeyCode, ClientKeyKind};

    let mut state = ClientShellState::new(ClientShellConfig::from_config(&Config::default()));
    state.set_host_reports_key_releases(true);
    state.set_snapshot(Box::new(snapshot()));
    state.set_pane_surface(surface());

    // Russian layout: Ctrl+\u{441} is the C key; Ctrl goes up before C.
    let press = state.handle_input_bytes(b"\x1b[1089::99;5u");
    assert_eq!(
        pane_key_events(&press),
        [(ClientKeyCode::Char('c'), ClientKeyKind::Press)]
    );
    let release = state.handle_input_bytes(b"\x1b[1089::99;1:3u");
    assert_eq!(
        pane_key_events(&release),
        [(ClientKeyCode::Char('c'), ClientKeyKind::Release)]
    );

    // Plain Cyrillic typing still releases as its own key.
    let _ = state.handle_input_bytes(b"\x1b[1089::99;;1089u");
    let release = state.handle_input_bytes(b"\x1b[1089::99;1:3u");
    assert_eq!(
        pane_key_events(&release),
        [(ClientKeyCode::Char('\u{441}'), ClientKeyKind::Release)]
    );
}

#[test]
fn unmatched_release_never_takes_a_held_key_while_herdr_owns_another_press() {
    use crate::protocol::{ClientKeyCode, ClientKeyKind};

    let mut state = ClientShellState::new(ClientShellConfig::from_config(&Config::default()));
    state.set_host_reports_key_releases(true);
    state.set_snapshot(Box::new(snapshot()));
    state.set_pane_surface(surface());

    // Hold `a` in the pane, then press the prefix: Herdr owns that press.
    let _ = state.handle_input_bytes(b"a");
    let _ = state.handle_input_bytes(b"\x1b[98;5u");
    // A release the leases cannot name must not be charged to the held `a`.
    let stray = state.handle_input_bytes(b"\x1b[47;1:3u");
    assert!(pane_key_events(&stray).is_empty());
    let release = state.handle_input_bytes(b"\x1b[97;1:3u");
    assert_eq!(
        pane_key_events(&release),
        [(ClientKeyCode::Char('a'), ClientKeyKind::Release)]
    );
}

#[test]
fn physical_release_uses_the_leased_press_code_with_current_modifiers() {
    let mut state = ClientShellState::new(ClientShellConfig::from_config(&Config::default()));
    state.set_snapshot(Box::new(snapshot()));
    state.set_pane_surface(surface());
    let press = crate::input::TerminalKey::new(KeyCode::Char('x'), KeyModifiers::empty())
        .with_windows_record(crate::input::WindowsKeyRecord {
            key_down: true,
            repeat_count: 1,
            virtual_key_code: 0x58,
            virtual_scan_code: 0x2d,
            unicode: 0,
            control_key_state: 0,
        });
    state.handle_raw_events(vec![RawInputEvent::Key(press)]);
    let release = crate::input::TerminalKey::new(KeyCode::Char('z'), KeyModifiers::SHIFT)
        .with_kind(crossterm::event::KeyEventKind::Release)
        .with_windows_record(crate::input::WindowsKeyRecord {
            key_down: false,
            repeat_count: 1,
            virtual_key_code: 0x5a,
            virtual_scan_code: 0x2d,
            unicode: 0,
            control_key_state: 0x0010,
        });

    let outcome = state.handle_raw_events(vec![RawInputEvent::Key(release)]);

    assert!(matches!(
        &outcome.requests[..],
        [ClientMessage::ClientShellPaneInput { events, .. }]
            if matches!(
                &events[..],
                [ClientPaneInputEvent::Key {
                    code: crate::protocol::ClientKeyCode::Char('x'),
                    modifiers,
                    kind: crate::protocol::ClientKeyKind::Release,
                    physical_key_id: Some(0x2d),
                    ..
                }] if *modifiers == KeyModifiers::SHIFT.bits()
            )
    ));
}

#[test]
fn highlighted_search_match_copies_after_in_flight_repeat() {
    let mut state = ClientShellState::new(ClientShellConfig::from_config(&Config::default()));
    state.set_snapshot(Box::new(snapshot()));
    let mut pane_surface = surface();
    pane_surface.panes[0].scroll = Some(crate::protocol::PaneSurfaceScrollMetrics {
        offset_from_bottom: 0,
        max_offset_from_bottom: 20,
        viewport_rows: 2,
    });
    state.set_pane_surface(pane_surface);
    state.compose(106, 20).expect("composed frame");
    let mut enter = ClientShellInput::default();
    state.record_binding(
        crate::input::KeybindMatch::Action(crate::input::KeybindAction::CopyMode),
        &mut enter,
    );
    let matches = vec![
        crate::api::types::PaneTextRange {
            start: crate::api::types::PaneTextPoint { row: 5, col: 2 },
            end: crate::api::types::PaneTextPoint { row: 5, col: 7 },
        },
        crate::api::types::PaneTextRange {
            start: crate::api::types::PaneTextPoint { row: 15, col: 1 },
            end: crate::api::types::PaneTextPoint { row: 15, col: 6 },
        },
    ];

    state.handle_raw_events(vec![RawInputEvent::Key(crate::input::TerminalKey::new(
        KeyCode::Char('/'),
        KeyModifiers::empty(),
    ))]);
    state.handle_raw_events(vec![RawInputEvent::Text(crate::input::TextCommit::new(
        "needle",
    ))]);
    let initial = state.handle_raw_events(vec![RawInputEvent::Key(
        crate::input::TerminalKey::new(KeyCode::Enter, KeyModifiers::empty()),
    )]);
    let [ClientShellAction::Endpoint { request, .. }] = &initial.actions[..] else {
        panic!("initial search request");
    };
    state.handle_endpoint_result(
        "boot-1",
        &request.id,
        Ok(copy_search_result(matches.clone(), Some(0))),
    );
    let repeat = state.handle_raw_events(vec![RawInputEvent::Key(crate::input::TerminalKey::new(
        KeyCode::Char('n'),
        KeyModifiers::empty(),
    ))]);
    let [ClientShellAction::Endpoint { request, .. }] = &repeat.actions[..] else {
        panic!("repeat search request");
    };
    let repeat_id = request.id.clone();

    let early_copy = state.handle_raw_events(vec![RawInputEvent::Key(
        crate::input::TerminalKey::new(KeyCode::Char('y'), KeyModifiers::empty()),
    )]);
    assert!(early_copy.actions.is_empty());
    assert_eq!(state.mode, ClientShellMode::Copy);

    let (_, actions) = state.handle_endpoint_result(
        "boot-1",
        &repeat_id,
        Ok(copy_search_result(matches, Some(1))),
    );
    assert_eq!(state.mode, ClientShellMode::Terminal);
    let selection_request_id = actions
        .iter()
        .find_map(|action| match action {
            ClientShellAction::Endpoint { request, .. }
                if matches!(
                    request.method,
                    crate::api::types::Method::PaneSelectionRead(_)
                ) =>
            {
                Some(request.id.clone())
            }
            _ => None,
        })
        .expect("deferred selection read");
    let (_, clipboard) = state.handle_endpoint_result(
        "boot-1",
        &selection_request_id,
        Ok(crate::api::types::ResponseResult::PaneSelection {
            pane_id: "pane_1".into(),
            text: "needle".into(),
        }),
    );
    assert!(matches!(
        &clipboard[..],
        [ClientShellAction::ClipboardWrite(bytes)] if bytes == b"needle"
    ));
}

#[test]
fn pixel_host_reports_use_cells_without_target_pixel_mode_and_release_outside() {
    let mut state = ClientShellState::new(ClientShellConfig::from_config(&Config::default()));
    state.set_snapshot(Box::new(snapshot()));
    let mut pane_surface = surface();
    pane_surface.panes[0].mouse_reporting = true;
    state.set_pane_surface(pane_surface);
    state.compose(106, 20).expect("composed frame");
    let pane = state.hits.panes[0].clone();
    let geometry =
        crate::input::mouse::HostGeometry::new(106, 20, 1060, 400).expect("host geometry");
    let x = u32::from(pane.inner_rect.x) * 10 + 21;
    let y = u32::from(pane.inner_rect.y) * 20 + 21;

    let down = state.handle_pixel_mouse(format!("\x1b[<0;{x};{y}M").as_bytes(), geometry);
    assert!(matches!(
        &down.requests[..],
        [ClientMessage::ClientShellPaneInput { events, .. }]
            if matches!(
                &events[..],
                [ClientPaneInputEvent::Mouse {
                    position: ClientMousePosition::Cell { column: 2, row: 1 },
                    ..
                }]
            )
    ));

    state.hits.panes.clear();
    let release = state.handle_pixel_mouse(b"\x1b[<0;1;1m", geometry);
    assert!(matches!(
        &release.requests[..],
        [ClientMessage::ClientShellPaneInput { pane_id, events }]
            if pane_id == "pane_1"
                && matches!(
                    &events[..],
                    [ClientPaneInputEvent::Mouse {
                        kind: crate::protocol::ClientMouseKind::Up(
                            crate::protocol::ClientMouseButton::Left
                        ),
                        position: ClientMousePosition::Cell { .. },
                        ..
                    }]
                )
    ));
    assert!(state.pane_mouse_gesture.is_none());
}

#[test]
fn shell_targets_unconsumed_input_and_keeps_prefix_local() {
    let config = ClientShellConfig::from_config(&Config::default());
    let mut state = ClientShellState::new(config);
    state.set_snapshot(Box::new(snapshot()));

    let text = state.handle_input_bytes(b"hello");
    assert_eq!(text.requests.len(), 1);
    let ClientMessage::ClientShellPaneInput { pane_id, events } = &text.requests[0] else {
        panic!("expected targeted pane input");
    };
    assert_eq!(pane_id, "pane_1");
    assert_eq!(events.len(), 5);
    assert!(matches!(
        &events[0],
        ClientPaneInputEvent::Key {
            code: crate::protocol::ClientKeyCode::Char('h'),
            generated_text: Some(text),
            ..
        } if text == "h"
    ));

    let interrupt = state.handle_input_bytes(b"\x1b[99;5u");
    assert_eq!(interrupt.requests.len(), 1);
    let ClientMessage::ClientShellPaneInput { events, .. } = &interrupt.requests[0] else {
        panic!("expected semantic interrupt");
    };
    assert!(matches!(
        &events[..],
        [ClientPaneInputEvent::Key {
            code: crate::protocol::ClientKeyCode::Char('c'),
            modifiers,
            kind: crate::protocol::ClientKeyKind::Press,
            ..
        }] if *modifiers == KeyModifiers::CONTROL.bits()
    ));

    let alt = state.handle_input_bytes(b"\x1b[120;3u");
    let ClientMessage::ClientShellPaneInput { events, .. } = &alt.requests[0] else {
        panic!("expected semantic alt key");
    };
    assert!(matches!(
        &events[..],
        [ClientPaneInputEvent::Key {
            code: crate::protocol::ClientKeyCode::Char('x'),
            modifiers,
            ..
        }] if *modifiers == KeyModifiers::ALT.bits()
    ));
    assert!(state.handle_input_bytes(&[0x02]).exit.is_none());
    let detach = state.handle_input_bytes(b"q");
    assert_eq!(detach.exit, Some(crate::client::ClientExit::Closed));
    assert!(detach.requests.is_empty());
}

#[test]
fn pane_key_release_keeps_the_press_target() {
    let mut state = ClientShellState::new(ClientShellConfig::from_config(&Config::default()));
    state.set_snapshot(Box::new(snapshot()));

    let press = state.handle_input_bytes(b"\x1b[99;5u");
    let release = state.handle_input_bytes(b"\x1b[99;5:3u");
    let ClientMessage::ClientShellPaneInput {
        pane_id: press_target,
        ..
    } = &press.requests[0]
    else {
        panic!("expected targeted press");
    };
    let ClientMessage::ClientShellPaneInput {
        pane_id: release_target,
        events,
    } = &release.requests[0]
    else {
        panic!("expected targeted release");
    };
    assert_eq!(release_target, press_target);
    assert!(matches!(
        &events[..],
        [ClientPaneInputEvent::Key {
            kind: crate::protocol::ClientKeyKind::Release,
            ..
        }]
    ));
}

#[test]
fn help_overlay_uses_live_keymap_and_owns_filter_state() {
    let mut state = ClientShellState::new(ClientShellConfig::from_config(&Config::default()));
    state.set_snapshot(Box::new(snapshot()));
    state.set_pane_surface(surface());
    let mut open = ClientShellInput::default();
    state.record_binding(
        crate::input::KeybindMatch::Action(crate::input::KeybindAction::Help),
        &mut open,
    );
    let initial = state.compose(106, 30).expect("help overlay");
    let text = initial
        .cells
        .chunks(initial.width as usize)
        .map(|row| {
            row.iter()
                .map(|cell| cell.symbol.as_str())
                .collect::<String>()
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(text.contains("keybinds"));
    assert!(text.contains("prefix mode"));

    assert!(state.handle_input_bytes(b"/").actions.is_empty());
    assert!(state.handle_input_bytes(b"workspace").actions.is_empty());
    let filtered = state.compose(106, 30).expect("filtered help");
    let text = filtered
        .cells
        .chunks(filtered.width as usize)
        .map(|row| {
            row.iter()
                .map(|cell| cell.symbol.as_str())
                .collect::<String>()
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(text.contains("workspace navigation"));
    assert!(!text.contains("prefix mode"));
    assert!(filtered
        .cursor
        .as_ref()
        .is_some_and(|cursor| cursor.visible));

    assert!(state.handle_input_bytes(b"\x1b").repaint);
    assert!(matches!(state.overlay, Some(ClientShellOverlay::Help(_))));
    assert!(state.handle_input_bytes(b"\x1b").repaint);
    assert!(state.overlay.is_none());
}

#[test]
fn rename_pane_empty_value_is_preserved_as_a_clear_request() {
    let mut snapshot = snapshot();
    snapshot.panes[0].label = Some("build".into());
    let mut state = ClientShellState::new(ClientShellConfig::from_config(&Config::default()));
    state.set_snapshot(Box::new(snapshot));
    let mut open = ClientShellInput::default();
    state.record_binding(
        crate::input::KeybindMatch::Action(crate::input::KeybindAction::RenamePane),
        &mut open,
    );
    assert!(state.handle_input_bytes(&[0x15]).actions.is_empty());
    let save = state.handle_input_bytes(b"\r");
    let [ClientShellAction::Endpoint { request, .. }] = &save.actions[..] else {
        panic!("pane rename should use endpoint API");
    };
    assert!(matches!(
        &request.method,
        crate::api::types::Method::PaneRename(params)
            if params.pane_id == "pane_1" && params.label.as_deref() == Some("")
    ));
}

#[test]
fn styled_client_composition_preserves_pane_hyperlinks() {
    for uri in [
        "https://example.test",
        "obsidian://open?vault=meta&file=note.md",
    ] {
        for draw_host_cursor in [false, true] {
            let mut state =
                ClientShellState::new(ClientShellConfig::from_config(&Config::default()));
            state.set_snapshot(Box::new(snapshot()));
            let mut pane_surface = surface();
            let linked = Buffer::with_lines(["LIVE", "PANE"]);
            pane_surface.frame = FrameData::from_ratatui_buffer_with_hyperlinks(
                &linked,
                None,
                &[((0, 0), "L".into(), uri.into())],
            );
            state.set_pane_surface(pane_surface);
            let mut selection = crate::input::selection::Selection::absolute_range(
                "pane_1".to_owned(),
                (0, 0),
                (0, 1),
            );
            assert!(selection.finish());
            state.selection = Some(selection);
            let frame = state.compose(106, 20).expect("composed frame");
            let hit = &state.hits.panes[0];
            let index = usize::from(hit.inner_rect.y) * usize::from(frame.width)
                + usize::from(hit.inner_rect.x);
            let link = frame.cells[index].hyperlink.expect("linked cell") as usize;
            assert_eq!(frame.hyperlinks[link], uri);
            let x = hit.inner_rect.x;
            let y = hit.inner_rect.y;
            let mut client = crate::client::state::ClientState::test_new();
            client.draw_host_cursor = draw_host_cursor;
            let mut terminal = crate::ghostty::Terminal::new(106, 20, 0).unwrap();
            for (phase, (capture, repaint)) in [
                (false, false),
                (true, false),
                (false, false),
                (true, true),
                (true, false),
                (false, true),
            ]
            .into_iter()
            .enumerate()
            {
                client.shell_mouse_capture_preference = capture;
                // Effective mouse reporting may still be requested by a pane app.
                client.mouse_capture_active = true;
                client.repaint_pending = repaint;
                let mut frame = state.compose(106, 20).expect("linked semantic frame");
                let link = frame.cells[index].hyperlink.expect("retained link") as usize;
                assert_eq!(frame.hyperlinks[link], uri);
                // Change the linked cell on the diff pass so it must be painted again.
                if phase == 4 {
                    frame.frame.cells[index].symbol = "D".into();
                }
                frame.frame.cursor = Some(crate::protocol::CursorState {
                    x: x + 1,
                    y,
                    visible: true,
                    shape: Default::default(),
                });
                let expected = frame.cells[index].symbol.clone();
                let mut output = Vec::new();
                assert!(client.try_present_frame_to(&mut output, frame));
                terminal.write(&output);
                assert_eq!(
                    terminal.viewport_hyperlink_uri(x, u32::from(y)).unwrap(),
                    (!capture).then_some(uri.to_owned()),
                    "host link ownership must follow configured capture for {uri}"
                );
                let (_, label) = terminal.screen_cell(x, u32::from(y)).unwrap();
                assert_eq!(label, expected.chars().map(u32::from).collect::<Vec<_>>());
            }
        }
    }
}

#[test]
fn every_configured_prefix_enters_prefix_mode() {
    let mut config = Config::default();
    config.keys.prefix =
        crate::config::BindingConfig::Many(vec!["ctrl+space".to_owned(), "ctrl+s".to_owned()]);
    let mut state = ClientShellState::new(ClientShellConfig::from_config(&config));
    state.set_snapshot(Box::new(snapshot()));

    for combo in [
        (KeyCode::Char(' '), KeyModifiers::CONTROL),
        (KeyCode::Char('s'), KeyModifiers::CONTROL),
    ] {
        let _ = state.handle_raw_events(vec![RawInputEvent::Key(crate::input::TerminalKey::new(
            combo.0, combo.1,
        ))]);
        assert_eq!(state.mode, ClientShellMode::Prefix);

        let _ = state.handle_raw_events(vec![RawInputEvent::Key(crate::input::TerminalKey::new(
            KeyCode::Esc,
            KeyModifiers::empty(),
        ))]);
        assert_eq!(state.mode, ClientShellMode::Terminal);
    }
}

fn pane_text_commits(outcome: &ClientShellInput) -> Vec<String> {
    outcome
        .requests
        .iter()
        .filter_map(|request| match request {
            ClientMessage::ClientShellPaneInput { events, .. } => Some(events),
            _ => None,
        })
        .flatten()
        .filter_map(|event| match event {
            ClientPaneInputEvent::TextCommit(text) => Some(text.clone()),
            _ => None,
        })
        .collect()
}

/// A Kitty host that Herdr switched to report-all for prefix or navigate
/// mode. Plain text can still arrive: Tern ignores report-all, IMEs commit
/// text, and Ghostty `text:` binds type their bytes (#5255).
fn report_all_kitty_host_state(snapshot: crate::protocol::ClientShellSnapshot) -> ClientShellState {
    let mut state = ClientShellState::new(ClientShellConfig::from_config(&Config::default()));
    state.set_host_reports_key_releases(true);
    state.set_host_reports_all_keys(true);
    state.set_snapshot(Box::new(snapshot));
    state.set_pane_surface(surface());
    state
}

#[test]
fn plain_text_after_the_prefix_runs_the_prefix_binding_on_a_report_all_host() {
    // Prefix as a key report, then a plain `q` (Tern, IME commit).
    let mut state = report_all_kitty_host_state(snapshot());
    let _ = state.handle_input_bytes(b"\x1b[98;5u");
    assert_eq!(state.mode, ClientShellMode::Prefix);
    let detach = state.handle_input_bytes(b"q");
    assert!(
        detach.exit == Some(crate::client::ClientExit::Closed),
        "plain q after a reported prefix must detach"
    );
    assert!(pane_text_commits(&detach).is_empty());

    // Raw prefix byte and the key in one write (Ghostty `text:` bind).
    let mut state = report_all_kitty_host_state(snapshot());
    let detach = state.handle_input_bytes(b"\x02q");
    assert!(
        detach.exit == Some(crate::client::ClientExit::Closed),
        "one-write ^B q must detach"
    );
    assert!(pane_text_commits(&detach).is_empty());
}

#[test]
fn plain_text_in_navigate_mode_runs_the_navigate_binding_on_a_report_all_host() {
    let mut snapshot = snapshot();
    let mut second = snapshot.workspaces[0].clone();
    second.workspace_id = "ws_2".into();
    second.number = 2;
    second.label = "second".into();
    second.focused = false;
    snapshot.workspaces.push(second);
    let mut state = report_all_kitty_host_state(snapshot);

    let _ = state.handle_input_bytes(b"\x1b[98;5u");
    let _ = state.handle_input_bytes(b"\x1b[119u");
    assert_eq!(state.mode, ClientShellMode::Navigate);
    let jump = state.handle_input_bytes(b"2");
    assert!(
        jump.actions.iter().any(|action| matches!(
            action,
            ClientShellAction::Endpoint { request, .. }
                if matches!(
                    &request.method,
                    crate::api::types::Method::WorkspaceFocus(target)
                        if target.workspace_id == "ws_2"
                )
        )),
        "plain 2 in navigate mode must focus workspace 2"
    );
}

#[test]
fn committed_text_still_reaches_a_report_all_pane_as_text() {
    // The #5017 behavior #5255 must keep: in a pane that asked for every key,
    // IME and compose commits arrive as text, not invented key reports.
    let mut state = report_all_kitty_host_state(snapshot());
    assert_eq!(state.mode, ClientShellMode::Terminal);
    let cjk = state.handle_input_bytes("\u{4f60}\u{597d}".as_bytes());
    assert_eq!(pane_text_commits(&cjk).concat(), "\u{4f60}\u{597d}");
    let ascii = state.handle_input_bytes(b"n");
    assert_eq!(pane_text_commits(&ascii), ["n"]);

    // And after leaving prefix mode the pane gets text commits again.
    let _ = state.handle_input_bytes(b"\x1b[98;5u");
    let _ = state.handle_input_bytes(b"\x1b");
    assert_eq!(state.mode, ClientShellMode::Terminal);
    let after = state.handle_input_bytes("\u{3042}".as_bytes());
    assert_eq!(pane_text_commits(&after).concat(), "\u{3042}");
}

// Protect live ForeRSI workflows from accidental single-chord Ctrl+C termination with a
// Claude Code-style inline second-Ctrl+C window while keeping archived exit immediate,
// native detach intact, and window topology unified.
#[test]
fn fore_rsi_confirms_live_ctrl_c_and_locks_window_topology() {
    let mut config = ClientShellConfig::from_config(&Config::default());
    config.fore_rsi = true;
    config.fore_rsi_confirm_stop = true;
    let mut snap = snapshot();
    snap.panes[0].tokens = vec![("forersi_view".into(), "progress".into())];
    let mut agent_pane = snap.panes[0].clone();
    agent_pane.pane_id = "pane_agent".into();
    agent_pane.focused = false;
    agent_pane.tokens = vec![
        ("forersi_group".into(), "global".into()),
        ("forersi_member".into(), "coordinator".into()),
        ("forersi_state".into(), "running".into()),
    ];
    snap.panes.push(agent_pane);
    snap.fore_rsi_sidebar = Some(crate::protocol::ForeRsiSidebarModel {
        version: 1,
        progress_pane_id: "pane_1".into(),
        has_active_agents: true,
        has_agent_panes: true,
        ..Default::default()
    });
    snap.agents.push(crate::protocol::ClientShellAgent {
        pane_id: "pane_agent".into(),
        workspace_id: snap.workspaces[0].workspace_id.clone(),
        tab_id: snap.tabs[0].tab_id.clone(),
        name: Some("coordinator".into()),
        display_agent: Some("pi".into()),
        agent: Some("pi".into()),
        title: None,
        terminal_title: None,
        terminal_title_stripped: None,
        agent_status: crate::api::types::AgentStatus::Working,
        state_change_seq: 1,
        state_labels: Vec::new(),
        tokens: Vec::new(),
        focused: false,
    });

    let mut state = ClientShellState::new(config);
    state.set_snapshot(Box::new(snap.clone()));
    state.set_pane_surface(surface());
    state.compose(106, 24).expect("compose fore-rsi shell");

    assert!(state.hits.sidebar_new_terminal.is_empty());
    assert!(state.hits.new_workspace.is_empty());
    assert!(state.hits.new_tab.is_empty());

    let first_ctrl_c = state.handle_input_bytes(&[0x03]);
    assert!(first_ctrl_c.exit.is_none());
    assert!(first_ctrl_c.requests.is_empty());
    assert!(state.overlay.is_none());
    assert!(state.fore_rsi_stop_armed_until.is_some());
    let armed_frame = state
        .compose(106, 24)
        .expect("compose armed fore-rsi shell")
        .frame;
    let bottom_row: String = (0..armed_frame.width)
        .map(|x| {
            let idx = usize::from(armed_frame.height - 1) * usize::from(armed_frame.width)
                + usize::from(x);
            armed_frame.cells[idx].symbol.as_str()
        })
        .collect();
    assert!(bottom_row.contains("Ctrl+C"));

    // Plain Esc disarms the inline hint without forwarding Esc into the focused agent pane.
    let cancel = state.handle_input_bytes(b"\x1b");
    assert!(cancel.exit.is_none());
    assert!(cancel.requests.is_empty());
    assert!(state.fore_rsi_stop_armed_until.is_none());

    // Any normal typing disarms the inline hint and passes straight through to the focused pane,
    // and expiring the deadline also disarms without user input.
    let _ = state.handle_input_bytes(&[0x03]);
    assert!(state.fore_rsi_stop_armed_until.is_some());
    let typed = state.handle_input_bytes(b"a");
    assert!(typed.exit.is_none());
    assert!(state.fore_rsi_stop_armed_until.is_none());
    assert!(!typed.requests.is_empty());

    let _ = state.handle_input_bytes(&[0x03]);
    let expired_at = state.fore_rsi_stop_armed_until.expect("armed deadline");
    assert!(state.tick_fore_rsi_stop_arm(expired_at));
    assert!(state.fore_rsi_stop_armed_until.is_none());

    // Prefix bindings that create, split, or close individual windows are rejected,
    // while native detach (`Ctrl+B` then `q`) exits cleanly without stopping the session.
    for action in [
        crate::input::KeybindAction::NewWorkspace,
        crate::input::KeybindAction::NewTab,
        crate::input::KeybindAction::SplitVertical,
        crate::input::KeybindAction::SplitHorizontal,
        crate::input::KeybindAction::ClosePane,
        crate::input::KeybindAction::CloseTab,
        crate::input::KeybindAction::CloseWorkspace,
    ] {
        let mut rejected = ClientShellInput::default();
        state.record_binding(crate::input::KeybindMatch::Action(action), &mut rejected);
        assert!(
            rejected.actions.is_empty(),
            "{action:?} must not mutate topology"
        );
        assert!(
            state.overlay.is_none(),
            "{action:?} must not open creation/close overlays"
        );
    }

    let detach = state.handle_input_bytes(b"\x02q");
    assert_eq!(detach.exit, Some(crate::client::ClientExit::Closed));

    // Pressing Ctrl+C twice within the window stops the live session, even if the host
    // terminal reports Kitty modifier press/release events between the two chords.
    let _ = state.handle_input_bytes(&[0x03]);
    let _ = state.handle_raw_events(vec![
        RawInputEvent::Key(
            crate::input::TerminalKey::new(KeyCode::Char('c'), KeyModifiers::CONTROL)
                .with_kind(crossterm::event::KeyEventKind::Release),
        ),
        RawInputEvent::Key(crate::input::TerminalKey::new(
            KeyCode::Modifier(crossterm::event::ModifierKeyCode::LeftControl),
            KeyModifiers::CONTROL,
        )),
    ]);
    assert!(state.fore_rsi_stop_armed_until.is_some());
    let confirmed = state.handle_input_bytes(&[0x03]);
    assert_eq!(confirmed.exit, Some(crate::client::ClientExit::StopSession));

    // Inactive `has_active_agents = false` models exit on a single Ctrl+C, whereas active
    // models require two presses (even for headless zero-PTY panes with empty `agents`).
    let make_progress_config = || {
        let mut progress_config = ClientShellConfig::from_config(&Config::default());
        progress_config.fore_rsi = true;
        progress_config.fore_rsi_confirm_stop = true;
        progress_config.fore_rsi_progress = true;
        progress_config
    };
    let mut inactive_snap = snap.clone();
    inactive_snap
        .fore_rsi_sidebar
        .as_mut()
        .expect("sidebar model")
        .has_active_agents = false;
    let mut immediate_shell = ClientShellState::new(make_progress_config());
    immediate_shell.set_snapshot(Box::new(inactive_snap));
    immediate_shell.set_pane_surface(surface());
    let exit = immediate_shell.handle_input_bytes(&[0x03]);
    assert_eq!(
        exit.exit,
        Some(crate::client::ClientExit::StopSession),
        "inactive sidebar model should exit on a single Ctrl+C"
    );

    let mut headless_running_snap = snap.clone();
    headless_running_snap.agents.clear();
    let mut headless_shell = ClientShellState::new(make_progress_config());
    headless_shell.set_snapshot(Box::new(headless_running_snap.clone()));
    headless_shell.set_pane_surface(surface());
    assert!(headless_shell.handle_input_bytes(&[0x03]).exit.is_none());
    assert!(headless_shell.fore_rsi_stop_armed_until.is_some());

    let mut stopped_wf_snap = headless_running_snap;
    stopped_wf_snap
        .fore_rsi_sidebar
        .as_mut()
        .expect("sidebar model")
        .has_active_agents = false;
    state.set_snapshot(Box::new(stopped_wf_snap));
    let exited_agent_ctrl_c = state.handle_input_bytes(&[0x03]);
    assert_eq!(
        exited_agent_ctrl_c.exit,
        Some(crate::client::ClientExit::StopSession)
    );

    snap.panes.retain(|pane| pane.pane_id != "pane_agent");
    snap.agents.clear();
    if let Some(model) = snap.fore_rsi_sidebar.as_mut() {
        model.has_active_agents = false;
        model.has_agent_panes = false;
    }
    state.set_snapshot(Box::new(snap));
    let finished_exit = state.handle_input_bytes(&[0x03]);
    assert_eq!(
        finished_exit.exit,
        Some(crate::client::ClientExit::StopSession)
    );
}

// Verify ForeRSI sidebar renders Work progress as a clickable shortcut without a horizontal
// rule, keeps detach + language toggle + menu non-overlapping on the footer down to minimum
// width, omits duplicate detach from the popup menu, and switches chrome between English and
// Chinese atomically via the shared ui-language file.
#[test]
fn fore_rsi_sidebar_footer_actions_and_bilingual_chrome() {
    struct TempDirCleanup(std::path::PathBuf);
    impl Drop for TempDirCleanup {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    let temp_dir = std::env::temp_dir().join(format!(
        "fore-rsi-shell-ui-language-test-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&temp_dir);
    let _cleanup = TempDirCleanup(temp_dir.clone());
    let ui_lang_path = temp_dir.join("forersi").join("ui-language");

    let rendered_lines = |frame: &FrameData| -> Vec<String> {
        frame
            .cells
            .chunks(usize::from(frame.width))
            .map(|row| {
                let mut line = String::new();
                let mut skip = 0usize;
                for cell in row {
                    if skip > 0 {
                        skip -= 1;
                        continue;
                    }
                    skip = UnicodeWidthStr::width(cell.symbol.as_str()).saturating_sub(1);
                    line.push_str(&cell.symbol);
                }
                line
            })
            .collect()
    };
    // Row index of a sidebar member showing `name` followed by `state`, plus the terminal cell
    // where `state` starts, so assertions check the shared state column rather than spacing.
    let member_row = |rows: &[String], name: &str, state: &str| -> Option<(usize, usize)> {
        rows.iter().enumerate().find_map(|(index, row)| {
            let name_end = row.find(&format!("{name} "))? + name.len();
            let state_start = name_end + row[name_end..].find(state)?;
            row[name_end..state_start]
                .chars()
                .all(|ch| ch == ' ')
                .then(|| (index, UnicodeWidthStr::width(&row[..state_start])))
        })
    };

    crate::client::shell::tests::render::sidebar_fore_rsi::with_test_ui_language_path(
        &ui_lang_path,
        || {
            use crate::protocol::{
                ForeRsiSidebarBudget, ForeRsiSidebarControls, ForeRsiSidebarGlobalAlert,
                ForeRsiSidebarGroup, ForeRsiSidebarInnerSession, ForeRsiSidebarMember,
                ForeRsiSidebarModel, ForeRsiSidebarStatus, ForeRsiTone, LocalizedText,
                LocalizedTiers,
            };

            let loc = |en: &str, zh: &str| LocalizedText {
                en: en.into(),
                zh: zh.into(),
            };
            let tiers = |en: &[&str], zh: &[&str]| LocalizedTiers {
                en: en.iter().map(|s| (*s).into()).collect(),
                zh: zh.iter().map(|s| (*s).into()).collect(),
            };
            let make_member_model = |pane_id: &str,
                                     name: &str,
                                     icon: &str,
                                     tone: ForeRsiTone,
                                     en_state: &str,
                                     zh_state: &str| {
                ForeRsiSidebarMember {
                    pane_id: pane_id.into(),
                    match_pane_ids: Vec::new(),
                    display_name: name.into(),
                    icon: icon.into(),
                    tone,
                    muted_name: tone == ForeRsiTone::Paused,
                    state_labels: tiers(&[en_state], &[zh_state]),
                    column_full: loc(en_state, zh_state),
                    column_compact: loc(en_state, zh_state),
                    allow_slack_expand: false,
                }
            };

            let mut config = ClientShellConfig::from_config(&Config::default());
            config.fore_rsi = true;
            let mut snap = snapshot();
            snap.focused_pane_id = Some("pane_coord".into());
            snap.panes[0].focused = false;
            snap.panes[0].tokens = vec![("forersi_view".into(), "progress".into())];
            let template_pane = snap.panes[0].clone();
            for (pid, focused) in [
                ("pane_coord", true),
                ("pane_watchdog", false),
                ("pane_exp", false),
                ("pane_experimenter_1", false),
                ("pane_experimenter_2", false),
                ("pane_sup", false),
                ("pane_des", false),
                ("pane_inner_exp", false),
                ("pane_old_exp_6", false),
                ("pane_old_exp_7", false),
                ("pane_old_exp_8", false),
            ] {
                let mut pane = template_pane.clone();
                pane.pane_id = pid.into();
                pane.terminal_id = format!("term_{pid}");
                pane.focused = focused;
                pane.tokens.clear();
                snap.panes.push(pane);
            }

            let base_model = ForeRsiSidebarModel {
                version: 1,
                root_session_dir: String::new(),
                session_dir: String::new(),
                progress_pane_id: "pane_1".into(),
                progress_label: loc("Work progress", "工作进展"),
                viewed_inner_session: String::new(),
                inner_sessions_label: loc("Inner sessions", "子会话"),
                has_active_agents: true,
                has_agent_panes: true,
                groups: vec![
                    ForeRsiSidebarGroup {
                        key: "global".into(),
                        label: loc("global", "全局"),
                        members: vec![make_member_model(
                            "pane_coord",
                            "coordinator",
                            "●",
                            ForeRsiTone::Green,
                            "running",
                            "运行中",
                        )],
                    },
                    ForeRsiSidebarGroup {
                        key: "watchdogs".into(),
                        label: loc("watchdogs", "巡检池"),
                        members: vec![make_member_model(
                            "pane_watchdog",
                            "watchdog-1",
                            "○",
                            ForeRsiTone::Mauve,
                            "sleeping",
                            "休眠中",
                        )],
                    },
                    ForeRsiSidebarGroup {
                        key: "explorers".into(),
                        label: loc("explorers", "探索池"),
                        members: vec![make_member_model(
                            "pane_exp",
                            "explorer-1",
                            "○",
                            ForeRsiTone::Blue,
                            "ready",
                            "已就绪",
                        )],
                    },
                    ForeRsiSidebarGroup {
                        key: "experimenters".into(),
                        label: loc("experimenters", "实验池"),
                        members: vec![
                            make_member_model(
                                "pane_experimenter_1",
                                "experimenter-1",
                                "○",
                                ForeRsiTone::Mauve,
                                "sleeping",
                                "休眠中",
                            ),
                            make_member_model(
                                "pane_experimenter_2",
                                "experimenter-2",
                                "○",
                                ForeRsiTone::Teal,
                                "waiting",
                                "等待中",
                            ),
                        ],
                    },
                    ForeRsiSidebarGroup {
                        key: "supervisors".into(),
                        label: loc("supervisors", "监督池"),
                        members: vec![make_member_model(
                            "pane_sup",
                            "supervisor-1",
                            "●",
                            ForeRsiTone::Green,
                            "running",
                            "运行中",
                        )],
                    },
                    ForeRsiSidebarGroup {
                        key: "designers".into(),
                        label: loc("designers", "设计池"),
                        members: vec![make_member_model(
                            "pane_des",
                            "designer-1",
                            "○",
                            ForeRsiTone::Teal,
                            "waiting",
                            "等待中",
                        )],
                    },
                ],
                inner_sessions: Vec::new(),
                status: None,
                budget: None,
                controls: None,
                global_alert: None,
            };
            snap.fore_rsi_sidebar = Some(base_model);

            let mut state = ClientShellState::new(config);
            state.set_snapshot(Box::new(snap.clone()));
            state.set_pane_surface(surface());

            // Minimum sidebar width (18) with attention badge keeps footer controls non-overlapping.
            state.sidebar_width = 18;
            state.sidebar_width_manual = true;
            state.set_snapshot(Box::new(snap.clone()));
            let mut narrow_surface = surface();
            narrow_surface.projection_revision = snap.revision;
            state.set_pane_surface(narrow_surface);
            state.compose(106, 24).expect("compose narrow fore-rsi");
            assert!(!state.hits.language_toggle.is_empty());
            assert!(!state.hits.sidebar_detach.is_empty());
            assert!(!state.hits.global_launcher.is_empty());
            assert!(state.hits.language_toggle.right() < state.hits.sidebar_detach.x);
            assert!(state.hits.sidebar_detach.right() < state.hits.global_launcher.x);
            assert!(state.hits.global_launcher.right() <= state.hits.sidebar_toggle.x);

            // Default width (26) renders brand header, progress shortcut, aligned English rows, and Kitty logo.
            state.sidebar_width = 26;
            state.sidebar_width_manual = false;
            snap.revision = 2;
            let mut default_surface = surface();
            default_surface.projection_revision = 2;
            state.set_snapshot(Box::new(snap.clone()));
            state.set_pane_surface(default_surface);
            let en_frame = state
                .compose(106, 24)
                .expect("compose english fore-rsi")
                .frame;
            let en_rows = rendered_lines(&en_frame);
            let sidebar_content_w = usize::from(state.hits.sidebar_divider.x);
            let row1_sidebar: String = en_rows[1].chars().take(sidebar_content_w).collect();
            let row3_sidebar: String = en_rows[3].chars().take(sidebar_content_w).collect();
            let row4_sidebar: String = en_rows[4].chars().take(sidebar_content_w).collect();
            assert!(row1_sidebar.contains("ForeRSI"), "{row1_sidebar:?}");
            assert!(row3_sidebar.contains("◈ Work progress"), "{row3_sidebar:?}");
            assert!(row4_sidebar.trim().is_empty(), "{row4_sidebar:?}");

            state.set_kitty_graphics_enabled(true);
            state.set_graphics_cell_size(16, 34);
            let kitty_composed = state.compose(106, 24).expect("compose kitty brand logo");
            let kitty_rows = rendered_lines(&kitty_composed.frame);
            let kitty_row1: String = kitty_rows[1].chars().take(sidebar_content_w).collect();
            assert!(kitty_row1.trim().is_empty(), "{kitty_row1:?}");
            let kitty_bytes = kitty_composed.graphics.into_inline_bytes();
            let kitty_str = String::from_utf8_lossy(&kitty_bytes);
            assert!(kitty_str.contains("f=100,s=1640,v=414"), "{kitty_str:?}");
            let prev_sidebar_bg = state.config.palette.sidebar_bg;
            state.config.palette.sidebar_bg = ratatui::style::Color::Rgb(246, 248, 252);
            let light_bytes = state
                .compose(106, 24)
                .expect("compose light kitty brand logo")
                .graphics
                .into_inline_bytes();
            assert_ne!(light_bytes, kitty_bytes);
            state.config.palette.sidebar_bg = prev_sidebar_bg;
            state.set_kitty_graphics_enabled(false);
            state.set_graphics_cell_size(1, 1);
            let _ = state.compose(106, 24).expect("restore cell fallback");

            let en_text = en_rows.join("\n");
            let (_, coordinator_state_x) =
                member_row(&en_rows, "coordinator", "running").expect("coordinator row");
            let (designer_row, designer_state_x) =
                member_row(&en_rows, "designer-1", "waiting").expect("designer-1 row");
            assert_eq!(coordinator_state_x, designer_state_x, "{en_text}");
            let (_, experimenter_state_x) = member_row(&en_rows, "experimen…-2", "waiting")
                .expect("truncated experimenter-2 row");
            assert_eq!(experimenter_state_x, designer_state_x, "{en_text}");
            let en_buf = en_frame.to_ratatui_buffer().expect("english buffer");
            assert_eq!(
                en_buf[(2, designer_row as u16)].fg,
                state.config.palette.teal
            );
            assert!(
                en_text.contains("EN/中") && en_text.contains("detach") && en_text.contains("menu")
            );

            // Click language toggle: persists "zh\n" (0o600) and switches sidebar in 0ms without new RPC.
            let toggle = state.hits.language_toggle;
            let toggled = state.handle_raw_events(vec![RawInputEvent::Mouse(MouseEvent {
                kind: MouseEventKind::Down(MouseButton::Left),
                column: toggle.x,
                row: toggle.y,
                modifiers: KeyModifiers::empty(),
            })]);
            assert!(toggled.repaint);
            assert_eq!(
                std::fs::read_to_string(&ui_lang_path).expect("saved zh"),
                "zh\n"
            );
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt as _;
                let mode = std::fs::metadata(&ui_lang_path)
                    .expect("meta")
                    .permissions()
                    .mode()
                    & 0o777;
                assert_eq!(mode, 0o600);
            }

            let zh_frame = state
                .compose(106, 30)
                .expect("compose chinese sidebar")
                .frame;
            let zh_rows = rendered_lines(&zh_frame);
            let zh_text = zh_rows.join("\n");
            let zh_buf = zh_frame.to_ratatui_buffer().expect("chinese buffer");
            let (watchdog_row, watchdog_state_x) =
                member_row(&zh_rows, "watchdog-1", "休眠中").expect("watchdog-1 row");
            assert_eq!(
                zh_buf[(2, watchdog_row as u16)].fg,
                state.config.palette.mauve
            );
            assert!(
                zh_text.contains("◈ 工作进展")
                    && zh_text.contains("全局")
                    && zh_text.contains("巡检池")
            );
            assert!(zh_text.contains("探索池") && zh_text.contains("实验池"));
            for (name, full_state) in [
                ("coordinator", "运行中"),
                ("supervisor-1", "运行中"),
                ("designer-1", "等待中"),
                ("experimenter-1", "休眠中"),
                ("experimenter-2", "等待中"),
                ("explorer-1", "已就绪"),
            ] {
                let (_, state_x) = member_row(&zh_rows, name, full_state)
                    .unwrap_or_else(|| panic!("{name} row:\n{zh_text}"));
                assert_eq!(state_x, watchdog_state_x, "{name}:\n{zh_text}");
            }

            // Paused status, transparent budget row, and `▶ 恢复运行` pill.
            let resume_session_dir = temp_dir.join("resumable-session");
            let resume_dir_str = resume_session_dir.to_string_lossy().into_owned();
            let mut paused_snap = snap.clone();
            paused_snap.revision = 3;
            paused_snap.focused_pane_id = Some("pane_1".into());
            paused_snap.panes[0].focused = true;
            paused_snap.panes[1].focused = false;
            if let Some(m) = paused_snap.fore_rsi_sidebar.as_mut() {
                m.root_session_dir = resume_dir_str.clone();
                m.session_dir = resume_dir_str.clone();
                m.has_active_agents = false;
                m.status = Some(ForeRsiSidebarStatus {
                    glyph: "‖".into(),
                    prefix: loc("Status", "当前状态"),
                    label: loc("Paused", "已暂停"),
                    tone: ForeRsiTone::Yellow,
                    tinted: false,
                });
                m.budget = Some(ForeRsiSidebarBudget {
                    labels: tiers(
                        &["⚙ Accounts & Budgets", "⚙ Quota & Auth"],
                        &["⚙ 账号与预算"],
                    ),
                    tone: ForeRsiTone::Subtext,
                    alert_pill: false,
                });
                m.controls = Some(ForeRsiSidebarControls {
                    can_resume: true,
                    can_pause: false,
                    can_finish: false,
                    stopping_is_finish: None,
                });
            }
            let mut focused_surface = surface();
            focused_surface.projection_revision = 3;
            state.set_snapshot(Box::new(paused_snap));
            state.set_pane_surface(focused_surface);
            let paused_frame = state.compose(106, 24).expect("compose paused").frame;
            let paused_text = rendered_lines(&paused_frame).join("\n");
            assert!(paused_text.contains("◉ 工作进展"), "{paused_text}");
            assert!(paused_text.contains("‖ 当前状态") && paused_text.contains("已暂停"));
            assert!(paused_text.contains("▶ 恢复运行") && paused_text.contains("⚙ 账号与预算"));
            assert_eq!(
                state.hits.sidebar_resume.y + 2,
                state.hits.language_toggle.y
            );

            let budget_hit = state.hits.sidebar_budget;
            let budget_out = state.handle_raw_events(vec![RawInputEvent::Mouse(MouseEvent {
                kind: MouseEventKind::Down(MouseButton::Left),
                column: budget_hit.x + 1,
                row: budget_hit.y,
                modifiers: KeyModifiers::empty(),
            })]);
            assert!(
                matches!(
                    budget_out.actions.as_slice(),
                    [ClientShellAction::Endpoint { request, .. }]
                        if matches!(
                            &request.method,
                            crate::api::types::Method::ForersiCommand(params)
                                if params.command == "open_budget"
                                    && params.focus_pane_id.as_deref() == Some("pane_1")
                        )
                ),
                "expected open_budget ForersiCommand: {:?}",
                budget_out.actions
            );
            assert!(!resume_session_dir
                .join("runtime")
                .join(".view-request")
                .exists());

            let resume_hit = state.hits.sidebar_resume;
            let resume_out = state.handle_raw_events(vec![RawInputEvent::Mouse(MouseEvent {
                kind: MouseEventKind::Down(MouseButton::Left),
                column: resume_hit.x + 1,
                row: resume_hit.y,
                modifiers: KeyModifiers::empty(),
            })]);
            assert!(
                matches!(
                    resume_out.actions.as_slice(),
                    [ClientShellAction::Endpoint { request, .. }]
                        if matches!(
                            &request.method,
                            crate::api::types::Method::ForersiCommand(params)
                                if params.command == "resume"
                        )
                ),
                "expected resume ForersiCommand: {:?}",
                resume_out.actions
            );
            assert!(!resume_session_dir
                .join("runtime")
                .join(".resume-request")
                .exists());

            // Advertising a running session pins `• 当前状态  运行中` + `‖ 暂停` + `■ 终止`.
            let mut running_snap = state.snapshot.as_deref().expect("snapshot").clone();
            running_snap.revision = 4;
            if let Some(m) = running_snap.fore_rsi_sidebar.as_mut() {
                m.has_active_agents = true;
                m.status = Some(ForeRsiSidebarStatus {
                    glyph: "•".into(),
                    prefix: loc("Status", "当前状态"),
                    label: loc("Running", "运行中"),
                    tone: ForeRsiTone::Green,
                    tinted: false,
                });
                m.controls = Some(ForeRsiSidebarControls {
                    can_resume: false,
                    can_pause: true,
                    can_finish: true,
                    stopping_is_finish: None,
                });
                let mut wait_member = make_member_model(
                    "pane_inner_exp",
                    "explorer-9",
                    "○",
                    ForeRsiTone::Teal,
                    "waiting",
                    "等待中",
                );
                wait_member.state_labels = tiers(
                    &["await #12 eval", "#12 eval", "#12ev"],
                    &["等 #12 评测", "等#12评测", "等#12测"],
                );
                wait_member.allow_slack_expand = true;
                m.inner_sessions = vec![
                    ForeRsiSidebarInnerSession {
                        name: "inner-live".into(),
                        node_badge: "#1".into(),
                        live: true,
                        default_open: true,
                        groups: vec![ForeRsiSidebarGroup {
                            key: "explorers".into(),
                            label: loc("explorers", "探索池"),
                            members: vec![wait_member],
                        }],
                    },
                    ForeRsiSidebarInnerSession {
                        name: "inner-old".into(),
                        node_badge: "#0".into(),
                        live: false,
                        default_open: false,
                        groups: vec![ForeRsiSidebarGroup {
                            key: "explorers".into(),
                            label: loc("explorers", "探索池"),
                            members: vec![make_member_model(
                                "pane_old_exp_7",
                                "explorer-7",
                                "‖",
                                ForeRsiTone::Paused,
                                "paused",
                                "已暂停",
                            )],
                        }],
                    },
                ];
            }
            let mut running_surface = surface();
            running_surface.projection_revision = 4;
            state.set_snapshot(Box::new(running_snap));
            state.set_pane_surface(running_surface);
            let running_frame = state.compose(106, 40).expect("compose running").frame;
            let running_rows = rendered_lines(&running_frame);
            let running_text = running_rows.join("\n");
            assert!(running_text.contains("• 当前状态") && running_text.contains("运行中"));
            assert!(running_text.contains("‖ 暂停") && running_text.contains("■ 终止"));
            assert!(running_text.contains("子会话") && running_text.contains("▾ ● inner-live"));
            assert!(running_text.contains("▸ ○ inner-old") && !running_text.contains("explorer-7"));
            assert!(
                member_row(&running_rows, "explorer-9", "等 #12 评测")
                    .or_else(|| member_row(&running_rows, "explorer-9", "等#12评测"))
                    .or_else(|| member_row(&running_rows, "explorer-9", "等#12测"))
                    .is_some(),
                "{running_text}"
            );

            // Light theme renders soft elevated pills without dark blocks.
            let prev_palette = state.config.palette.clone();
            state.config.palette = Palette::catppuccin_latte();
            state.host_appearance = Some(crate::host_term::theme::HostAppearance::Light);
            let light_running_frame = state
                .compose(106, 24)
                .expect("compose light running controls")
                .frame;
            assert_eq!(state.current_client_capabilities().light_theme, Some(true));
            assert!(!resume_session_dir
                .join("runtime")
                .join(".client-light")
                .exists());
            let light_buf = light_running_frame.to_ratatui_buffer().expect("light buf");
            assert_eq!(
                light_buf[(state.hits.sidebar_pause.x + 2, state.hits.sidebar_pause.y)].bg,
                ratatui::style::Color::Rgb(230, 235, 242)
            );
            state.config.palette = prev_palette;
            state.host_appearance = None;
            let _ = state
                .compose(106, 40)
                .expect("restore dark running controls");
            assert_eq!(state.current_client_capabilities().light_theme, Some(false));
            assert!(!resume_session_dir
                .join("runtime")
                .join(".client-light")
                .exists());
            // Across narrow sidebar widths (`18..=25`), both left and right control pills remain
            // crisp without ASCII brackets and `sidebar_finish` stays reachable.
            let prev_sidebar_w = state.config.sidebar_width;
            for narrow_w in [18_u16, 20, 22, 25] {
                state.config.sidebar_width = narrow_w;
                let narrow_frame = state
                    .compose(106, 24)
                    .expect("compose narrow running controls")
                    .frame;
                assert!(
                    !state.hits.sidebar_finish.is_empty(),
                    "missing finish hit at sidebar_width={narrow_w}"
                );
                let narrow_text = rendered_lines(&narrow_frame).join("\n");
                assert!(
                    narrow_text.contains("■ 终止") && !narrow_text.contains("[■ 终止]"),
                    "expected soft-pill terminate without brackets at width={narrow_w}:\n{narrow_text}"
                );
            }
            state.config.sidebar_width = prev_sidebar_w;
            let _ = state
                .compose(106, 40)
                .expect("restore standard width running controls");
            let finish_hit = state.hits.sidebar_finish;
            let finish_out = state.handle_raw_events(vec![RawInputEvent::Mouse(MouseEvent {
                kind: MouseEventKind::Down(MouseButton::Left),
                column: finish_hit.x + 1,
                row: finish_hit.y,
                modifiers: KeyModifiers::empty(),
            })]);
            assert!(
                matches!(
                    finish_out.actions.as_slice(),
                    [ClientShellAction::Endpoint { request, .. }]
                        if matches!(
                            &request.method,
                            crate::api::types::Method::ForersiCommand(params)
                                if params.command == "finish"
                        )
                ),
                "expected finish ForersiCommand: {:?}",
                finish_out.actions
            );
            assert!(!resume_session_dir
                .join("runtime")
                .join(".stop-request")
                .exists());

            // Clicking `inner-live` emits `view_switch` (`inner:inner-live`) over `herdr.sock`.
            let inner_switch = state
                .hits
                .fore_rsi_view_switches
                .iter()
                .find(|h| h.inner_session.as_deref() == Some("inner-live"))
                .expect("inner-live switch")
                .rect;
            let inner_switch_out =
                state.handle_raw_events(vec![RawInputEvent::Mouse(MouseEvent {
                    kind: MouseEventKind::Down(MouseButton::Left),
                    column: inner_switch.x + 1,
                    row: inner_switch.y,
                    modifiers: KeyModifiers::empty(),
                })]);
            assert!(
                matches!(
                    inner_switch_out.actions.as_slice(),
                    [ClientShellAction::Endpoint { request, .. }]
                        if matches!(
                            &request.method,
                            crate::api::types::Method::ForersiCommand(params)
                                if params.command == "view_switch"
                                    && params.target.as_deref() == Some("inner:inner-live")
                        )
                ),
                "expected inner:inner-live view_switch ForersiCommand: {:?}",
                inner_switch_out.actions
            );
            assert!(!resume_session_dir
                .join("runtime")
                .join(".view-request")
                .exists());
            let mut inner_active_snap = state.snapshot.as_deref().expect("snapshot").clone();
            inner_active_snap.revision = 5;
            if let Some(m) = inner_active_snap.fore_rsi_sidebar.as_mut() {
                m.viewed_inner_session = "inner-live".into();
            }
            let mut inner_active_surface = surface();
            inner_active_surface.projection_revision = 5;
            state.set_snapshot(Box::new(inner_active_snap));
            state.set_pane_surface(inner_active_surface);
            let inner_active_frame = state.compose(106, 40).expect("compose inner active").frame;
            let inner_active_text = rendered_lines(&inner_active_frame).join("\n");
            assert!(
                inner_active_text.contains(" ◈ 工作进展"),
                "{inner_active_text}"
            );
            assert!(
                inner_active_text.contains(" │ ◉ 工作进展"),
                "{inner_active_text}"
            );

            // Clicking `▸` on `inner-old` expands its dormant members (`explorer-7`).
            let old_toggle = state
                .hits
                .fore_rsi_inner_toggles
                .iter()
                .find(|h| h.inner_session == "inner-old")
                .expect("inner-old toggle")
                .rect;
            let _ = state.handle_raw_events(vec![RawInputEvent::Mouse(MouseEvent {
                kind: MouseEventKind::Down(MouseButton::Left),
                column: old_toggle.x + 1,
                row: old_toggle.y,
                modifiers: KeyModifiers::empty(),
            })]);
            let expanded_text =
                rendered_lines(&state.compose(106, 48).expect("expanded old").frame).join("\n");
            assert!(expanded_text.contains("explorer-7") && expanded_text.contains("已暂停"));

            // Global alert pill hidden on focused progress pane, visible & clickable on agent pane.
            let mut alert_snap = state.snapshot.as_deref().expect("snap").clone();
            alert_snap.revision = 6;
            alert_snap.panes[0].focused = true;
            if let Some(m) = alert_snap.fore_rsi_sidebar.as_mut() {
                m.global_alert = Some(ForeRsiSidebarGlobalAlert {
                    kind: "quota_ready".into(),
                    glyph: "●".into(),
                    headline: loc(
                        "gemini-4-neon quota reset ready",
                        "gemini-4-neon 额度预计已重置",
                    ),
                    tone: ForeRsiTone::Ready,
                    uses_view_request: true,
                    can_resume: true,
                    primary_full: loc("[▶ Resume]", "[▶ 恢复运行]"),
                    primary_compact: loc("[▶ Run]", "[▶ 恢复]"),
                    secondary_full: loc("[Accounts]", "[账号与预算]"),
                    secondary_compact: loc("[Acct]", "[账号]"),
                    secondary_primary_style: false,
                });
            }
            let mut s6 = surface();
            s6.projection_revision = 6;
            state.set_snapshot(Box::new(alert_snap.clone()));
            state.set_pane_surface(s6);
            let _ = state.compose(116, 30).expect("alert on progress");
            assert!(state.hits.fore_rsi_alert_resume.is_empty());

            alert_snap.revision = 7;
            alert_snap.panes[0].focused = false;
            alert_snap.focused_pane_id = Some("pane_inner_exp".into());
            let mut s7 = surface();
            s7.projection_revision = 7;
            state.set_snapshot(Box::new(alert_snap));
            state.set_pane_surface(s7);
            let alert_text =
                rendered_lines(&state.compose(116, 30).expect("alert on agent").frame).join("\n");
            assert!(
                alert_text.contains("● gemini-4-neon 额度预计已重置"),
                "{alert_text}"
            );
            assert!(alert_text.contains("▶ 恢复运行"), "{alert_text}");
            assert!(
                !state.hits.fore_rsi_alert_resume.is_empty()
                    && !state.hits.fore_rsi_alert_budget.is_empty(),
                "Expected clickable alert pill buttons on focused agent pane"
            );
            let alert_hit = state.hits.fore_rsi_alert_resume;
            let alert_resume_out =
                state.handle_raw_events(vec![RawInputEvent::Mouse(MouseEvent {
                    kind: MouseEventKind::Down(MouseButton::Left),
                    column: alert_hit.x + 1,
                    row: alert_hit.y,
                    modifiers: KeyModifiers::empty(),
                })]);
            assert!(
                matches!(
                    alert_resume_out.actions.as_slice(),
                    [ClientShellAction::Endpoint { request, .. }]
                        if matches!(
                            &request.method,
                            crate::api::types::Method::ForersiCommand(params)
                                if params.command == "resume_alert"
                        )
                ),
                "expected resume_alert ForersiCommand: {:?}",
                alert_resume_out.actions
            );

            // Incremental row-0 `PaneSurfacePatch` updates from an underlying PTY console must fall
            // back to full shell composition (`Applied(None)`) while the top-right global alert pill
            // is active, rather than blitting raw pane cells directly through the alert banner.
            let base_surface = state
                .pane_surface
                .as_ref()
                .expect("active alert surface")
                .clone();
            let mut overwritten_cell = base_surface.frame.cells[0].clone();
            overwritten_cell.symbol = "X".into();
            let row0_patch = crate::protocol::PaneSurfacePatch {
                boot_id: base_surface.boot_id.clone(),
                projection_revision: base_surface.projection_revision,
                base_surface_revision: base_surface.surface_revision,
                surface_revision: base_surface.surface_revision + 1,
                panes: base_surface.panes.clone(),
                rows: vec![crate::protocol::PaneSurfacePatchRow {
                    x: 0,
                    y: 0,
                    cells: vec![overwritten_cell; usize::from(base_surface.frame.width)],
                }],
                cursor: base_surface.frame.cursor.clone(),
            };
            assert!(
                matches!(
                    state.apply_pane_surface_patch(row0_patch),
                    crate::client::shell::surface_patch::ClientPaneSurfacePatchOutcome::Applied(
                        None
                    )
                ),
                "Active global alert pill must block direct row-0 surface patch blitting"
            );
            let recomposed_alert_frame = state
                .compose(116, 30)
                .expect("recompose alert after row-0 patch")
                .frame;
            let recomposed_alert_text = rendered_lines(&recomposed_alert_frame).join("\n");
            assert!(
                recomposed_alert_text.contains("● gemini-4-neon 额度预计已重置")
                    && recomposed_alert_text.contains("▶ 恢复运行")
                    && recomposed_alert_text.contains("账号与预算"),
                "{recomposed_alert_text}"
            );

            // Clearing `global_alert` hides the floating alert pill cleanly.
            let mut cleared_alert = state.snapshot.as_deref().expect("alert snapshot").clone();
            cleared_alert.revision = 8;
            if let Some(m) = cleared_alert.fore_rsi_sidebar.as_mut() {
                m.global_alert = None;
            }
            let mut cleared_surface = surface();
            cleared_surface.projection_revision = 8;
            state.set_snapshot(Box::new(cleared_alert));
            state.set_pane_surface(cleared_surface);
            let _ = state.compose(116, 30).expect("compose cleared alert");
            assert!(state.hits.fore_rsi_alert_resume.is_empty());

            // Context menu, detach, prefix bar, and switching back to EN.
            let pane_rect = state.hits.panes[0].rect;
            let _ = state.handle_raw_events(vec![RawInputEvent::Mouse(MouseEvent {
                kind: MouseEventKind::Down(MouseButton::Right),
                column: pane_rect.x + 1,
                row: pane_rect.y + 1,
                modifiers: KeyModifiers::empty(),
            })]);
            let ctx_text =
                rendered_lines(&state.compose(106, 24).expect("ctx menu").frame).join("\n");
            assert!(ctx_text.contains("缩放窗格"), "{ctx_text}");
            let detach_hit = state.hits.sidebar_detach;
            let detached = state.handle_raw_events(vec![RawInputEvent::Mouse(MouseEvent {
                kind: MouseEventKind::Down(MouseButton::Left),
                column: detach_hit.x + 1,
                row: detach_hit.y,
                modifiers: KeyModifiers::empty(),
            })]);
            assert_eq!(detached.exit, Some(crate::client::ClientExit::Closed));

            state.mode = ClientShellMode::Prefix;
            let prefix_bottom = rendered_lines(&state.compose(106, 24).expect("prefix").frame)
                .pop()
                .unwrap_or_default();
            assert!(prefix_bottom.contains("前缀") && prefix_bottom.contains("取消"));
            let toggle_en = state.hits.language_toggle;
            let _ = state.handle_raw_events(vec![RawInputEvent::Mouse(MouseEvent {
                kind: MouseEventKind::Down(MouseButton::Left),
                column: toggle_en.x,
                row: toggle_en.y,
                modifiers: KeyModifiers::empty(),
            })]);
            assert_eq!(
                std::fs::read_to_string(&ui_lang_path).expect("saved en"),
                "en\n"
            );
        },
    );
}

#[test]
fn passive_mouse_hover_coalesces_bursts_and_deduplicates_same_cell() {
    let mut state = ClientShellState::new(ClientShellConfig::from_config(&Config::default()));
    state.overlay = None;
    let snap = snapshot();
    let mut pane_surface = surface();
    pane_surface.panes[0].mouse_reporting = true;
    state.set_snapshot(Box::new(snap));
    state.set_pane_surface(pane_surface);
    let _ = state
        .compose(106, 24)
        .expect("compose mouse-reporting pane");
    let pane_hit = state.hits.panes[0].clone();

    let moved = |column, row| {
        RawInputEvent::Mouse(MouseEvent {
            kind: MouseEventKind::Moved,
            column,
            row,
            modifiers: KeyModifiers::empty(),
        })
    };

    // A burst of three back-to-back passive Moved packets forwards only the latest hover cell.
    let burst = state.handle_raw_events(vec![
        moved(pane_hit.inner_rect.x, pane_hit.inner_rect.y),
        moved(pane_hit.inner_rect.x + 1, pane_hit.inner_rect.y),
        moved(pane_hit.inner_rect.x + 2, pane_hit.inner_rect.y + 1),
    ]);
    assert_eq!(burst.requests.len(), 1);

    // Repeating passive hover on the exact same cell sends zero duplicate IPC traffic.
    let same_cell = state.handle_raw_events(vec![moved(
        pane_hit.inner_rect.x + 2,
        pane_hit.inner_rect.y + 1,
    )]);
    assert!(same_cell.requests.is_empty());

    // Moving onto the left sidebar clears the hover cell so returning to (2, 1) re-delivers it.
    let leave = state.handle_raw_events(vec![moved(1, 2)]);
    assert!(leave.requests.is_empty());
    let reenter = state.handle_raw_events(vec![moved(
        pane_hit.inner_rect.x + 2,
        pane_hit.inner_rect.y + 1,
    )]);
    assert_eq!(reenter.requests.len(), 1);
}
