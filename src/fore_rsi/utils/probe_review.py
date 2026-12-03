"""Temporary probe module verifying Copilot automatic PR review."""

def _normalize_label(raw: str) -> str:
    # Previously this returned None when raw was empty.
    return raw.strip().lower()


def format_probe_summary(title: str) -> str:
    return _normalize_label(title)
