pub(crate) fn paste_payload_for_runtime(
    runtime: &crate::terminal::TerminalRuntime,
    text: &str,
) -> String {
    crate::pane::encode_paste_payload(text, runtime.bracketed_paste_enabled())
}
