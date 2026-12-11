"""``docker login`` for the runner image registry, without leaking the credential.

The registry token is handed to ``docker login --password-stdin`` on stdin, so it
is never part of a command line (``ps``, process audit, a logged ``cmd``). What
can still carry it is the *output* of the login: a registry or credential-helper
error may quote the user, the token or the base64 ``user:token`` pair the docker
CLI derives for its config file. This module therefore

* never echoes the command or its arguments,
* reports the result to the caller as ``(ok, message)`` where ``message`` has
  passed :func:`redact_login_output` (token, user, the derived base64 pair and
  credential-shaped text are masked, the text is shortened), and
* is the only place that reads the login output.

Behaviour of the caller is unchanged: a failed login is not fatal here (the image
pull that follows decides), it is only reported.
"""
from __future__ import annotations

import asyncio
import base64

from .config import registry_host
from .redaction import MASK, SecretRedactor

#: A registry error is a sentence; more than this is not worth a job log.
MAX_MESSAGE_CHARS = 300
#: A user name shorter than this is not masked ("ci" would also hit "decision" and
#: ruin the message without protecting anything); the token is masked at any length.
_MIN_USER_MASK_LENGTH = 3


def redact_login_output(text: str, *, user: str = "", token: str = "") -> str:
    """Mask the credential, what is derived from it and credential-shaped text in
    the output of ``docker login``; shorten the result to one log-line."""
    if not isinstance(text, str) or not text:
        return ""
    secrets: list[str] = []
    if token:
        secrets.append(token)
        if user:
            pair = f"{user}:{token}".encode("utf-8")
            secrets.append(base64.b64encode(pair).decode("ascii"))
            secrets.append(base64.urlsafe_b64encode(pair).decode("ascii"))
    if user and len(user) >= _MIN_USER_MASK_LENGTH:
        secrets.append(user)
    # Longest first: the base64 pair contains neither user nor token verbatim, but
    # a token may contain the user ("ci" / "ci-token-..."): replace the long one first.
    for value in sorted({s for s in secrets if s}, key=len, reverse=True):
        text = text.replace(value, MASK)
    # Pattern pass (URL userinfo, Authorization headers, GitLab tokens); the length
    # floor of SecretRedactor does not matter for patterns.
    text = SecretRedactor().redact(text)
    text = " ".join(text.split())
    if len(text) > MAX_MESSAGE_CHARS:
        text = text[:MAX_MESSAGE_CHARS] + "..."
    return text


def registry_label(url: str | None) -> str:
    """``host[:port]`` of a registry URL for a log line, with any userinfo
    (``https://user:token@host``) dropped: a misconfigured URL must not put its
    credential into the log of the very check that rejects it."""
    text = (url or "").strip()
    if "@" in text:
        # Userinfo may hold a raw "/" (unencoded password): cut at the LAST "@" of the
        # whole string, then reduce what is left to its host. Never log the userinfo part.
        text = text.rsplit("@", 1)[-1]
    return registry_host(text).rsplit("@", 1)[-1]


async def docker_login(registry: str, user: str, token: str) -> tuple[bool, str]:
    """Run ``docker login <registry> -u <user> --password-stdin`` with the token on
    stdin. Returns ``(ok, message)``; ``message`` is already redacted and empty on
    success. Never raises for a failing login; a missing docker binary or a
    spawn error is reported the same way."""
    try:
        proc = await asyncio.create_subprocess_exec(
            "docker", "login", registry, "-u", user, "--password-stdin",
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
        )
        stdout, _ = await proc.communicate(input=token.encode("utf-8"))
    except OSError as exc:
        # str(exc) names the executable, never an argument value.
        return False, redact_login_output(f"could not run docker login: {type(exc).__name__}", user=user, token=token)
    if proc.returncode in (0, None):
        return True, ""
    output = stdout.decode("utf-8", errors="replace") if isinstance(stdout, (bytes, bytearray)) else ""
    return False, redact_login_output(f"exit {proc.returncode}: {output}", user=user, token=token)


__all__ = ["MAX_MESSAGE_CHARS", "docker_login", "redact_login_output", "registry_label"]
