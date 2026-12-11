#!/usr/bin/env python3
"""Refuse access details in the agent skills of this public repository.

Why: a skill file once carried real access details and had to be removed from the
whole git history. This check makes that hard to repeat. It is a tripwire for
honest mistakes, not a security boundary (see "What it cannot catch").

Scope
    Every file under ``.claude/`` that git tracks or would track (tracked plus
    untracked-but-not-ignored). Nothing else in the repository is scanned.
    Operator notes with real addresses belong in ``.claude/**/*.local.md``,
    which ``.gitignore`` keeps out of the repository.

What it reports (file, line and kind only; the matched text is NEVER printed)
    * addresses: private, CGNAT (100.64/10), link-local and public IPv4;
      IPv6 unique-local, link-local and global unicast
    * internal host names (``.int``, ``.lan``, ``.internal``, ``.local``, ...),
      matched case-insensitively
    * SSH targets: ``ssh [opts] user@host``, ``ssh <alias>``, ``scp``/``rsync``
      ``user@host:path`` and ``host:path``, ``ssh://user@host``
    * key paths: ``~/.ssh/``, ``$HOME/.ssh/``, ``/home/<u>/.ssh/``,
      ``/Users/<u>/.ssh/``, ``/root/.ssh/``
    * secrets: GitLab/GitHub/Anthropic/OpenAI-style/Vault/AWS/Slack token
      formats, JSON web tokens, PEM private key headers, ``Bearer``/``Basic``
      values, credentials inside URLs, and ``password``/``secret``/``token``/
      ``api_key`` assignments with a non-placeholder value

Placeholders stay allowed: ``CHANGE_ME``, ``<token>``, ``${VAR}``, ``$VAR``,
``{{ var }}``, ``...``, the ellipsis character, ``xxxx``, ``REDACTED``,
``your-...``. Documentation ranges (RFC 5737, RFC 3849/9637), loopback,
``localhost``, ``example.com``/``.example``/``.test``/``.invalid`` host names,
``host.docker.internal`` and ``*.cluster.local`` are allowed as well.

Ignore marker
    A line that contains ``skill-guard: ok`` is skipped entirely, for a value
    that is deliberately generic (for example a public DNS resolver in an
    example). Put the reason next to it, e.g. ``<!-- skill-guard: ok (public resolver) -->``.
    The marker silences every kind on that line: use it sparingly, a reviewer
    sees it in the diff.

What it cannot catch (a line-based regex linter)
    Values that are base64/hex/URL-encoded or otherwise obfuscated; a value
    split over several lines or built from several pieces; secrets without a
    recognisable format or key name (a bare password in prose); names that are
    sensitive but look like ordinary words; content of binary files other than
    printable runs. Review the diff of ``.claude/`` as well.

Fail behaviour
    Files that are not UTF-8 are decoded with a safe fallback (UTF-16 with BOM,
    else Latin-1) and scanned, never skipped; a file that cannot be read is a
    finding. Symlinks are scanned by their target text. If git cannot be
    queried the exit code is 2 (never 0). The repository root comes from
    ``git rev-parse --show-toplevel`` relative to this script, so the check
    works from any working directory.

Usage
    python3 scripts/check_skill_content.py            # exit 0 clean, 1 findings, 2 error
    pip install pre-commit && pre-commit install      # contributors: run it on commit

Run by CI (``.github/workflows/skill-content.yml``) and by pre-commit. Tests:
``pytest --noconftest tests/test_skill_content_guard.py``.
"""

from __future__ import annotations

import argparse
import ipaddress
import os
import re
import subprocess
import sys
import unicodedata
from pathlib import Path
from typing import Callable, Iterable, Optional

SCOPE = ".claude"
IGNORE_MARKER = re.compile(r"skill-guard:\s*ok\b", re.IGNORECASE)

# --- placeholders ----------------------------------------------------------------

_PLACEHOLDER_WORDS = re.compile(
    r"change[-_ ]?me|changeit|replace[-_ ]?me|redacted|placeholder|dummy|example|"
    r"your[-_ ]|insert[-_ ]|[-_]here\b|\btodo\b|\bfixme\b|<[^>]*>|\$\{|\{\{|%\{",
    re.IGNORECASE,
)
_GENERIC_WORDS = {
    "password", "passwd", "pass", "secret", "token", "key", "value", "string", "str",
    "none", "null", "nil", "true", "false", "yes", "no", "empty", "required", "optional",
    "user", "username", "admin", "secret_key", "api_key", "apikey",
}


def is_placeholder(value: str) -> bool:
    """True for a value that obviously stands for a secret instead of being one."""
    text = value.strip().strip("\"'`")
    if not text or text.lower() in _GENERIC_WORDS:
        return True
    if text[0] in "$<{[%@(…" or text.startswith(("...", "*", "#")):
        return True
    if "…" in text or "..." in text or re.search(r"\*{3,}", text):
        return True
    if re.search(r"x{4,}", text, re.IGNORECASE) or re.fullmatch(r"[x*._#-]+", text, re.IGNORECASE):
        return True
    return bool(_PLACEHOLDER_WORDS.search(text))


def _looks_like_name(value: str) -> bool:
    """Identifiers and file-like names (``self.token_value``, ``gitlab-token-v2``) are not secrets."""
    if re.fullmatch(r"[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)+", value):          # dotted attribute access
        return True
    segments = re.split(r"[_.-]", value)
    return len(segments) > 1 and all(re.fullmatch(r"[a-z]{2,}\d{0,2}", s) for s in segments)


# --- addresses ---------------------------------------------------------------------

_V4_NETS = {
    "private": [ipaddress.ip_network(n) for n in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")],
    "cgnat": [ipaddress.ip_network("100.64.0.0/10")],
    "link-local": [ipaddress.ip_network("169.254.0.0/16")],
}
# Not "public": this-network, loopback, documentation (RFC 5737), benchmarking, protocol
# assignments, 6to4 relay, multicast and reserved/broadcast space (netmasks live there).
_V4_ALLOWED = [
    ipaddress.ip_network(n)
    for n in (
        "0.0.0.0/8", "127.0.0.0/8", "192.0.0.0/24", "192.0.2.0/24", "192.88.99.0/24",
        "198.18.0.0/15", "198.51.100.0/24", "203.0.113.0/24", "224.0.0.0/3",
    )
]
_V4_RE = re.compile(r"(?<![\w.])(\d{1,3}(?:\.\d{1,3}){3})(?![\w]|\.\d)")
# "version 2.14.7.3", "pkg==2.14.7.3": a four-part version is not a public address. Only the
# PUBLIC class is excused, and only right after one of these words; private ranges always count.
_VERSION_CONTEXT = re.compile(r"(?:\b(?:version|ver|release|rev|build)|==|>=|<=|~=|!=)\s*[:=]?\s*$", re.IGNORECASE)
_V6_RE = re.compile(r"(?<![\w:.])(?:[0-9A-Fa-f]{0,4}:){2,7}[0-9A-Fa-f]{0,4}(?![\w:])")
_V6_ULA = ipaddress.ip_network("fc00::/7")
_V6_LINK = ipaddress.ip_network("fe80::/10")
_V6_GLOBAL = ipaddress.ip_network("2000::/3")
_V6_DOC = [ipaddress.ip_network("2001:db8::/32"), ipaddress.ip_network("3fff::/20")]


def classify_ipv4(text: str) -> Optional[str]:
    """Kind of an IPv4 literal worth reporting, else None."""
    try:
        addr = ipaddress.IPv4Address(text)
    except ValueError:
        return None
    for label, nets in _V4_NETS.items():
        if any(addr in n for n in nets):
            return {"private": "private IPv4 address", "cgnat": "CGNAT IPv4 address",
                    "link-local": "link-local IPv4 address"}[label]
    if any(addr in n for n in _V4_ALLOWED):
        return None
    return "public IPv4 address"


def classify_ipv6(text: str) -> Optional[str]:
    try:
        addr = ipaddress.IPv6Address(text)
    except ValueError:
        return None
    if addr in _V6_ULA:
        return "IPv6 unique-local address"
    if addr in _V6_LINK:
        return "IPv6 link-local address"
    if addr in _V6_GLOBAL and not any(addr in n for n in _V6_DOC):
        return "public IPv6 address"
    return None


# --- host names --------------------------------------------------------------------

_HOST_RE = re.compile(
    r"(?<![\w.-])([a-z0-9_-]+(?:\.[a-z0-9_-]+)*)\.(int|lan|internal|intranet|corp|local|localdomain|home\.arpa)"
    r"(?![\w(\[-]|\.\w)",
    re.IGNORECASE,
)
# First labels that make ``x.int`` / ``x.local`` a code expression, not a host.
_CODE_ROOTS = {
    "self", "cls", "this", "np", "numpy", "pd", "torch", "tf", "jnp", "ctypes", "math", "os", "sys",
    "builtins", "ctx", "obj", "opts", "options", "settings", "config", "cfg", "state", "props",
    "params", "env", "args", "data", "result", "job", "svc", "app", "cmd", "item", "module",
}
_GENERIC_HOST_SUFFIXES = (
    ".docker.internal", ".containers.internal", ".minikube.internal", ".lima.internal",
    ".testcontainers.internal", ".cluster.local", ".svc.local",
)


def _is_internal_hostname(label_part: str, tld: str) -> bool:
    full = f"{label_part}.{tld}".lower()
    if full == "cluster.local" or full.endswith(_GENERIC_HOST_SUFFIXES):
        return False
    return label_part.split(".")[0].lower() not in _CODE_ROOTS


# --- SSH ---------------------------------------------------------------------------

_SSH_CMD_RE = re.compile(r"(?<![\w./-])(ssh-copy-id|sshpass|ssh|scp|sftp|rsync|mosh)(?![\w./-])", re.IGNORECASE)
_SSH_URL_RE = re.compile(r"\bssh://(?:[^@/\s]+@)?([^\s/:?#]+)", re.IGNORECASE)
_USER_AT_HOST_RE = re.compile(r"^([A-Za-z_][\w.-]*)@([A-Za-z0-9][A-Za-z0-9._-]*|\[[0-9A-Fa-f:]+\])(?::|$)")
_SCP_HOST_RE = re.compile(r"^(?:[A-Za-z_][\w.-]*@)?([A-Za-z0-9][A-Za-z0-9._-]+|\[[0-9A-Fa-f:]+\]):(?!//)")
_SSH_LOOKAHEAD = 512          # characters of a line that belong to one ssh/scp command
_SSH_LOOKBEHIND = 64
_SSH_TOKENS = 12             # arguments looked at per command (options, target, first path)
_SSH_OPTS_WITH_VALUE = {
    "-b", "-c", "-D", "-E", "-e", "-F", "-I", "-i", "-J", "-L", "-l", "-m", "-O", "-o", "-p", "-P",
    "-Q", "-R", "-S", "-W", "-w",
}
_COMMAND_PREFIX = re.compile(
    r"(?:^|[`;|&($\"'#>*:-]|\b(?:sudo|exec|then|do|else|time|nohup|run|command|cmd))\s*$", re.IGNORECASE
)
_PROSE_WORDS = {
    "to", "into", "in", "from", "with", "as", "on", "and", "or", "the", "a", "an", "is", "for",
    "key", "keys", "access", "config", "agent", "tunnel", "tunnels", "connection", "command",
    "commands", "via", "by", "at", "not", "then", "before", "after", "when", "if", "once", "only",
    "directly", "first", "works", "will", "can", "must", "may", "should", "instead", "again", "it",
    "this", "that", "session", "login", "daemon", "client", "server", "setup", "setting",
}
_GENERIC_HOSTS = {
    "host", "hostname", "server", "remote", "remote-host", "remote_host", "target", "node",
    "machine", "example", "myhost", "myserver", "jumphost", "localhost", "alias", "name", "ip",
    "address", "user", "hostalias", "host-alias", "host_alias",
}
_PUBLIC_FORGES = {"github.com", "gitlab.com", "bitbucket.org", "ssh.dev.azure.com", "codeberg.org"}


def _generic_host(host: str) -> bool:
    """A host that is a placeholder or a deliberately public/documentation name."""
    h = host.strip("[]").strip(".").lower()
    if not h or not h[0].isalnum():
        return True
    if h in _GENERIC_HOSTS or h in _PUBLIC_FORGES or re.fullmatch(r"(?:host|server|node|remote|target|machine)[-_]?\d*", h):
        return True
    if h.startswith(("example", "your-", "my-")) or h.endswith(
        (".example", ".test", ".invalid", ".localhost", ".example.com", ".example.org", ".example.net")
    ):
        return True
    if re.fullmatch(r"\d{1,3}(?:\.\d{1,3}){3}", h) or ":" in h:
        return True                                  # literal addresses are classified by the IP rules
    return False


def _clean_token(token: str) -> str:
    return token.strip("`'\",;()")


def ssh_findings(line: str) -> bool:
    """True when ``line`` names a concrete SSH/SCP/rsync target."""
    for url in _SSH_URL_RE.finditer(line):
        if not _generic_host(url.group(1)):
            return True
    for command in _SSH_CMD_RE.finditer(line):
        name = command.group(1).lower()
        # Bounded look-ahead per command word: a line of thousands of "ssh a ssh a ..." stays linear.
        rest = re.split(r"[`;|&)]", line[command.end(): command.end() + _SSH_LOOKAHEAD], maxsplit=1)[0]
        skip_next = False
        first_positional = True
        for raw_token in rest.split(None, _SSH_TOKENS)[:_SSH_TOKENS]:
            token = _clean_token(raw_token)
            if skip_next:
                skip_next = False
                continue
            if token in _SSH_OPTS_WITH_VALUE:
                skip_next = True
                continue
            if not token or token.startswith("-"):
                continue
            user_host = _USER_AT_HOST_RE.match(token)
            if user_host and not _generic_host(user_host.group(2)):
                return True
            if name in {"scp", "rsync", "ssh-copy-id"}:
                scp_host = _SCP_HOST_RE.match(token)
                if scp_host and not user_host and not _generic_host(scp_host.group(1)) and len(scp_host.group(1)) > 1:
                    return True
            if first_positional and not user_host:
                first_positional = False
                if (
                    name in {"ssh", "sftp", "mosh"}
                    and command.group(1).islower()          # "SSH (port 22)" is prose, `ssh pve1` a command
                    and _COMMAND_PREFIX.search(line[max(0, command.start() - _SSH_LOOKBEHIND): command.start()])
                ):
                    alias = token.lower()
                    if (
                        re.fullmatch(r"[a-z0-9][a-z0-9._-]*", alias)
                        and alias not in _PROSE_WORDS
                        and not _generic_host(alias)
                    ):
                        return True
    return False


# --- key paths ---------------------------------------------------------------------

_SSH_PATH_RE = re.compile(
    r"(?:~|\$\{?HOME\}?|%USERPROFILE%|/home/[^/\s<>$]+|/Users/[^/\s<>$]+|/root|[A-Za-z]:\\Users\\[^\\\s<>$]+)"
    r"[/\\]\.ssh(?![\w-])",
    re.IGNORECASE,
)

# --- secrets -----------------------------------------------------------------------

# (kind, regex, group holding the secret body). The body must not be a placeholder.
_TOKEN_FORMATS: list[tuple[str, "re.Pattern[str]", int]] = [
    ("GitLab token", re.compile(r"\bgl(?:pat|ptt|rt|dt|oas|ft|imt|agent|cbt|soat)-([A-Za-z0-9_-]{16,})"), 1),
    ("GitHub token", re.compile(r"\b(?:gh[pousr]_|github_pat_)([A-Za-z0-9_]{20,})"), 1),
    ("Anthropic API key", re.compile(r"\bsk-ant-([A-Za-z0-9_-]{16,})"), 1),
    ("API key (sk- format)", re.compile(r"\bsk-(?!ant-)(?:proj-)?([A-Za-z0-9_-]{32,})"), 1),
    ("Vault token", re.compile(r"\bhv[sbr]\.([A-Za-z0-9_-]{20,})"), 1),
    ("AWS access key id", re.compile(r"\b(?:AKIA|ASIA)([0-9A-Z]{16})\b"), 1),
    ("Slack token", re.compile(r"\bxox[abprs]-([A-Za-z0-9-]{10,})"), 1),
    ("JSON web token", re.compile(r"\b(eyJ[A-Za-z0-9_-]{10,}\.eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]*)"), 1),
]
_PEM_RE = re.compile(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY[A-Z ]*-----")
_BEARER_RE = re.compile(r"\bbearer\s+([A-Za-z0-9._~+/=-]{20,})", re.IGNORECASE)
_BASIC_RE = re.compile(r"\bbasic\s+([A-Za-z0-9+/]{16,}={0,2})(?![\w+/=])", re.IGNORECASE)
_URL_CRED_RE = re.compile(r"(?<![\w+.-])[a-z][a-z0-9+.-]*://[^\s/:@<>$]*:([^\s/@<>$]+)@", re.IGNORECASE)
_ASSIGN_RE = re.compile(
    r"""(?<![\w.-])
        [\w.-]*?(?:password|passwd|pwd|secret|token|api[_-]?key|apikey|access[_-]?key|private[_-]?key|credentials?)
        (?!\w)["'`]?\s*[:=]\s*
        (?P<val>"[^"\n]*"|'[^'\n]*'|[^\s,;"'`)}\]]+)""",
    re.IGNORECASE | re.VERBOSE,
)


def _has_letter_and_digit(value: str) -> bool:
    return bool(re.search(r"[A-Za-z]", value) and re.search(r"\d", value))


def _real_assignment_value(raw: str) -> bool:
    """Does the right-hand side of ``password: <raw>`` look like an actual secret?"""
    quoted = raw[:1] in "\"'" and len(raw) >= 2
    value = raw.strip("\"'")
    if len(value) < 8 or is_placeholder(value):
        return False
    if re.search(r"\s", value) or value.isdigit() or value.startswith(("/", "./", "~")):
        return False
    if re.match(r"[A-Za-z][A-Za-z0-9+.-]*://", value) and "@" not in value:
        return False                                  # a plain URL is not a credential
    if not quoted and re.search(r"[(\[{]", value):
        return False                                  # code: ``token = fetch(...)``
    if _looks_like_name(value):
        return False
    return bool(re.search(r"\d|[!@#$%^&*+=~]", value))


# --- engine ------------------------------------------------------------------------


def _normalise(line: str) -> str:
    """Fold look-alike forms (full-width digits, zero-width characters) before matching."""
    text = unicodedata.normalize("NFKC", line)
    return "".join(ch for ch in text if unicodedata.category(ch) != "Cf")


def scan_line(raw_line: str) -> list[str]:
    """Kinds of access details on one line (empty when clean or marked ``skill-guard: ok``)."""
    if IGNORE_MARKER.search(raw_line):
        return []
    line = _normalise(raw_line)
    kinds: list[str] = []

    def add(kind: str) -> None:
        if kind not in kinds:
            kinds.append(kind)

    for match in _V4_RE.finditer(line):
        kind = classify_ipv4(match.group(1))
        if kind == "public IPv4 address" and _VERSION_CONTEXT.search(line[max(0, match.start(1) - 24): match.start(1)]):
            continue
        if kind:
            add(kind)
    for match in _V6_RE.finditer(line):
        kind = classify_ipv6(match.group(0))
        if kind:
            add(kind)
    for match in _HOST_RE.finditer(line):
        if _is_internal_hostname(match.group(1), match.group(2)):
            add("internal host name")
    if ssh_findings(line):
        add("SSH target")
    if _SSH_PATH_RE.search(line):
        add("SSH key path")
    for kind, pattern, group in _TOKEN_FORMATS:
        for match in pattern.finditer(line):
            if not is_placeholder(match.group(group)):
                add(kind)
    if _PEM_RE.search(line):
        add("private key (PEM header)")
    for match in _BEARER_RE.finditer(line):
        value = match.group(1)
        if _has_letter_and_digit(value) and not is_placeholder(value) and not _looks_like_name(value):
            add("bearer token")
    for match in _BASIC_RE.finditer(line):
        value = match.group(1)
        if (re.search(r"\d", value) or value.endswith("=")) and not is_placeholder(value):
            add("basic-auth credential")
    for match in _URL_CRED_RE.finditer(line):
        if not is_placeholder(match.group(1)):
            add("credentials in URL")
    for match in _ASSIGN_RE.finditer(line):
        if _real_assignment_value(match.group("val")):
            add("credential assignment")
    return kinds


_SPLIT_LINES = re.compile(r"\r\n|\r|\n")


def decode(data: bytes) -> str:
    """Decode without ever skipping a file: UTF-8, UTF-16 (BOM), else Latin-1 (cannot fail)."""
    if data.startswith((b"\xff\xfe", b"\xfe\xff")):
        try:
            return data.decode("utf-16")
        except UnicodeDecodeError:
            pass
    elif b"\x00" in data[:4096]:                       # UTF-16 without BOM: ASCII text has zero bytes at one parity
        sample = data[:4096]
        pairs = max(len(sample) // 2, 1)
        even_zero, odd_zero = sample[0::2].count(0) / pairs, sample[1::2].count(0) / pairs
        if max(even_zero, odd_zero) > 0.3 and min(even_zero, odd_zero) < 0.05:
            try:
                return data.decode("utf-16-be" if even_zero > odd_zero else "utf-16-le")
            except UnicodeDecodeError:
                pass
    try:
        return data.decode("utf-8-sig")
    except UnicodeDecodeError:
        return data.decode("latin-1")


def scan_text(text: str) -> list[tuple[int, str]]:
    """``(line number, kind)`` for every finding in ``text``."""
    findings: list[tuple[int, str]] = []
    for number, line in enumerate(_SPLIT_LINES.split(text), 1):
        findings += [(number, kind) for kind in scan_line(line)]
    return findings


def scan_file(path: Path) -> list[tuple[int, str]]:
    """Findings of one file; line 0 means the file itself (for example unreadable)."""
    try:
        if path.is_symlink():
            return scan_text(os.readlink(path))
        return scan_text(decode(path.read_bytes()))
    except OSError:
        return [(0, "unreadable file")]


def git(root: Path, *args: str) -> bytes:
    return subprocess.check_output(["git", "-C", str(root), *args], stderr=subprocess.PIPE)


def repo_root(start: Path) -> Path:
    out = subprocess.check_output(
        ["git", "-C", str(start), "rev-parse", "--show-toplevel"], text=True, stderr=subprocess.PIPE
    )
    return Path(out.strip())


def candidate_files(root: Path) -> list[str]:
    """Tracked plus untracked-but-not-ignored files under ``.claude/`` (repo-relative)."""
    raw = git(root, "ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", SCOPE)
    return sorted({name for name in raw.decode("utf-8", "surrogateescape").split("\0") if name})


def scan_repo(root: Path) -> list[tuple[str, int, str]]:
    findings: list[tuple[str, int, str]] = []
    for name in candidate_files(root):
        path = root / name
        if not path.is_symlink() and not path.is_file():
            if path.exists():
                findings.append((name, 0, "unreadable file"))
            continue                                   # tracked but deleted in the work tree
        findings += [(name, number, kind) for number, kind in scan_file(path)]
    return findings


def main(argv: Optional[Iterable[str]] = None, out: Callable[[str], None] = print) -> int:
    parser = argparse.ArgumentParser(description="Refuse access details under .claude/.")
    parser.add_argument("--root", type=Path, help="repository root (default: git toplevel of this script)")
    args = parser.parse_args(list(argv) if argv is not None else None)
    try:
        root = args.root or repo_root(Path(__file__).resolve().parent)
        findings = scan_repo(root)
    except (subprocess.CalledProcessError, OSError):
        out("skill-guard: cannot list the files with git; refusing to pass without a scan")
        return 2
    for name, number, kind in findings:
        out(f"{name}:{number}: {kind}" if number else f"{name}: {kind}")
    if findings:
        out(
            "Access details do not belong in a public repository: use CHANGE_ME and point to the "
            "controller repository. A deliberately generic value can carry 'skill-guard: ok' on its line."
        )
    return 1 if findings else 0


if __name__ == "__main__":
    sys.exit(main())
