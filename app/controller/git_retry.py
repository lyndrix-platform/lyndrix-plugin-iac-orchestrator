"""Retry policy for the repo sync (stage "Sync Repo").

A fleet-wide ingress redeploy (or any short network/Git-host blip) makes the
Git remote unreachable for a few minutes. A sync that fails once used to abort
the job at once; here transient failures are retried with exponential backoff
while permanent ones (auth, not found, conflicts) still fail immediately.
"""
from __future__ import annotations

import os
import re

# Substrings (lower case) of git/curl error text that mean "try again later".
_TRANSIENT_MARKERS = (
    "could not connect",
    "failed to connect",
    "connection refused",
    "connection timed out",
    "connection reset",
    "operation timed out",
    "timed out",
    "could not resolve host",
    "temporary failure in name resolution",
    "network is unreachable",
    "no route to host",
    "early eof",
    "rpc failed",
    "the remote end hung up unexpectedly",
    "unexpected disconnect",
    "ssl_connect",
    "gnutls_handshake",
    "tls connection was non-properly terminated",
)
_HTTP_5XX = re.compile(r"returned error:\s*5\d\d|http(?:/\d(?:\.\d)?)?\s*5\d\d|error:\s*5\d\d\b")

# Never retried, even when the text also contains a transient-looking marker.
_PERMANENT_MARKERS = (
    "authentication failed",
    "http basic: access denied",
    "permission denied",
    "could not read username",
    "repository not found",
    "not found",
    "returned error: 401",
    "returned error: 403",
    "returned error: 404",
    "dubious ownership",
    "merge conflict",
    "would be overwritten",
    "diverged",
)


def is_transient_git_error(message: str | None) -> bool:
    """True when the error text looks like a temporary network/server problem."""
    text = (message or "").lower()
    if not text:
        return False
    if any(marker in text for marker in _PERMANENT_MARKERS):
        return False
    return bool(_HTTP_5XX.search(text)) or any(marker in text for marker in _TRANSIENT_MARKERS)


def _env_number(name: str, default: float, cast=float) -> float:
    raw = os.environ.get(f"PLUGIN_IAC_ORCHESTRATOR_{name}")
    try:
        return cast(raw) if raw not in (None, "") else default
    except (TypeError, ValueError):
        return default


def retry_settings() -> tuple[int, float, float]:
    """``(attempts, base delay s, max delay s)``. Defaults: 5 attempts, 10 s base,
    doubling, capped at 60 s → waits 10+20+40+60 = 130 s in total."""
    attempts = max(1, int(_env_number("GIT_SYNC_RETRY_ATTEMPTS", 5, int)))
    base = max(0.0, _env_number("GIT_SYNC_RETRY_BASE_SECONDS", 10.0))
    cap = max(base, _env_number("GIT_SYNC_RETRY_MAX_SECONDS", 60.0))
    return attempts, base, cap


def backoff_delay(retry_no: int, base: float, cap: float) -> float:
    """Delay before retry number ``retry_no`` (1-based)."""
    return min(cap, base * (2 ** (retry_no - 1)))
