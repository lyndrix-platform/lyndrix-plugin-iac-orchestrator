"""Tests for ``scripts/check_skill_content.py`` (the access-details guard for ``.claude/``).

Self-contained: no core, no database, no docker. Runs with the normal pytest setup
or, without the plugin's conftest, as ``pytest --noconftest tests/test_skill_content_guard.py``
(what the CI workflow does).

Every fake secret is assembled at run time from pieces so that no literal in this file
looks like a real token to a secret scanner. Hosts and addresses are RFC 5737 /
example.com style or generic private ranges; no real internal name appears here.
"""
from __future__ import annotations

import importlib.util
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "check_skill_content.py"
_spec = importlib.util.spec_from_file_location("check_skill_content", _SCRIPT)
guard = importlib.util.module_from_spec(_spec)
sys.modules["check_skill_content"] = guard
_spec.loader.exec_module(guard)


def kinds(line: str) -> list[str]:
    return guard.scan_line(line)


def _tok(*parts: str) -> str:
    return "".join(parts)


FAKE_BODY = "aB3dE5fG7hJ9kL1mN3pQ5rS7tU9vW1xY3zA5"      # 36 chars, mixed, no x-run
GITLAB = _tok("glp", "at-", "aB3dE5fG7hJ9kL1mN3pQ")
GITHUB_CLASSIC = _tok("gh", "p_", FAKE_BODY)
GITHUB_FINE = _tok("github", "_pat_", "11AB3dE5f0aB3dE5fG7hJ9_kL1mN3pQ5rS7tU9vW1")
ANTHROPIC = _tok("sk", "-ant-", "api03-aB3dE5fG7hJ9kL1mN3pQ5rS7")
OPENAI = _tok("sk", "-", "aB3dE5fG7hJ9kL1mN3pQ5rS7tU9vW1xY")
VAULT = _tok("hv", "s.", "CAESIaB3dE5fG7hJ9kL1mN3pQ5")
AWS = _tok("AK", "IA", "ABCDEFGH23456789")
SLACK = _tok("xo", "xb-", "1234567890-aB3dE5fG7h")
JWT = _tok("ey", "Jhbgc", "iOiJIUzI1NiJ9.", "ey", "Jzdwii", "OiIxMjM0In0.", "sig_AbC123")
PEM = _tok("-----BEGIN ", "RSA PRIV", "ATE KEY-----")


# ---------------------------------------------------------------------------
# one positive and one negative case per pattern
# ---------------------------------------------------------------------------

POSITIVE = [
    # addresses
    ("host 10.20.30.40 is up", "private IPv4 address"),
    ("net 172.16.5.9", "private IPv4 address"),
    ("gw 192.168.1.1", "private IPv4 address"),
    ("range 192.168.0.0/16", "private IPv4 address"),
    ("peer 100.64.0.7", "CGNAT IPv4 address"),
    ("peer 100.127.255.1", "CGNAT IPv4 address"),
    ("dhcp fallback 169.254.12.7", "link-local IPv4 address"),
    ("resolver 8.8.8.8", "public IPv4 address"),
    ("host 2.14.7.3", "public IPv4 address"),
    ("version 10.0.0.1", "private IPv4 address"),
    ("ver 8.8.8.8 and then 9.9.9.9", "public IPv4 address"),
    ("dns 1.1.1.1/32", "public IPv4 address"),
    ("addr fd12:3456:789a::1", "IPv6 unique-local address"),
    ("addr FC00::5", "IPv6 unique-local address"),
    ("addr fe80::1ff:fe23:4567:890a", "IPv6 link-local address"),
    ("addr [2a02:1234::7]:443", "public IPv6 address"),
    # host names
    ("see nas.corp.int/path", "internal host name"),
    ("see NAS.Corp.INT", "internal host name"),
    ("mount //files.site.lan/share", "internal host name"),
    ("https://git.example.internal/x", "internal host name"),
    ("http://printer.local:631", "internal host name"),
    ("dc.office.home.arpa", "internal host name"),
    ("ldap://ad.corp.localdomain", "internal host name"),
    ("intra.corp.intranet", "internal host name"),
    # ssh
    ("ssh admin@pve-node1", "SSH target"),
    ("ssh -i key -p 2222 -o StrictHostKeyChecking=no first.last@box.site.org uptime", "SSH target"),
    ("`ssh pve-node1`", "SSH target"),
    ("$ ssh -J jump1 docker-box", "SSH target"),
    ("scp backup.tgz admin@store1:/data/", "SSH target"),
    ("scp -r ./out store1:/data", "SSH target"),
    ("rsync -a ./x deploy@builder.site.org:/srv", "SSH target"),
    ("git remote add o ssh://deploy@git.site.org/repo.git", "SSH target"),
    ("sftp ops@files-box", "SSH target"),
    # key paths
    ("cat ~/.ssh/id_ed25519", "SSH key path"),
    ("IdentityFile $HOME/.ssh/deploy", "SSH key path"),
    ("IdentityFile ${HOME}/.ssh/deploy", "SSH key path"),
    ("key at /home/alice/.ssh/id_rsa", "SSH key path"),
    ("key at /Users/alice.smith/.ssh/id_rsa", "SSH key path"),
    ("key at /root/.ssh/authorized_keys", "SSH key path"),
    ("key at C:\\Users\\bob\\.ssh\\id_rsa", "SSH key path"),
    # token formats
    (f"token {GITLAB}", "GitLab token"),
    (f"token {GITHUB_CLASSIC}", "GitHub token"),
    (f"token {GITHUB_FINE}", "GitHub token"),
    (f"key {ANTHROPIC}", "Anthropic API key"),
    (f"key {OPENAI}", "API key (sk- format)"),
    (f"vault {VAULT}", "Vault token"),
    (f"aws {AWS}", "AWS access key id"),
    (f"slack {SLACK}", "Slack token"),
    (f"jwt {JWT}", "JSON web token"),
    (PEM, "private key (PEM header)"),
    ("-----BEGIN " + "PRIVATE KEY-----", "private key (PEM header)"),
    ("-----BEGIN OPENSSH " + "PRIVATE KEY-----", "private key (PEM header)"),
    ("Authorization: Bearer 8f14e45fceea167a5a36dedd4bea2543", "bearer token"),
    ("Authorization: Basic dXNlcjpzM2NyM3QxMjM0NTY3", "basic-auth credential"),
    ("curl https://alice:hunter2hunter2@registry.example.com/v2", "credentials in URL"),
    # assignments
    ("password: hunter2hunter2", "credential assignment"),
    ('"password": "Tr0ub4dor&3xyz"', "credential assignment"),
    ("DB_PASSWORD=s3cr3tValue!", "credential assignment"),
    ("secret: 'abcd1234efgh5678'", "credential assignment"),
    ("token = 0123456789abcdef0123", "credential assignment"),
    ("X-Api-Key: 0123456789abcdef0123456789abcdef", "credential assignment"),
    ("client_secret=Zm9vYmFyMTIzNDU2", "credential assignment"),
    ("PGPASSWORD=Qwerty123456 psql", "credential assignment"),
]


@pytest.mark.parametrize(("line", "kind"), POSITIVE, ids=[f"{k}:{i}" for i, (_, k) in enumerate(POSITIVE)])
def test_positive(line, kind):
    assert kind in kinds(line)


NEGATIVE = [
    # placeholders
    "password: CHANGE_ME",
    "password: change-me-please-123",
    "password: <password>",
    "password: ${DB_PASSWORD}",
    "password: $DB_PASSWORD",
    "password: {{ vault.db_password }}",
    "token: <token>",
    "token: ...",
    "token: …",
    "token: xxxxxxxxxxxx",
    "token: ************",
    "secret: REDACTED-1234",
    "secret: your-secret-here-42",
    "api_key: ${API_KEY}",
    f"token {_tok('glp', 'at-', 'xxxxxxxxxxxxxxxxxxxx')}",
    f"token {_tok('gh', 'p_', 'x' * 36)}",
    f"key {_tok('sk', '-ant-', 'api03-xxxxxxxxxxxxxxxxxxxx')}",
    "Authorization: Bearer <token>",
    "Authorization: Bearer ${TOKEN}",
    "Authorization: Bearer $TOKEN",
    "curl https://user:${PASSWORD}@registry.example.com",
    "curl https://user:<password>@registry.example.com",
    "ssh admin@<host>",
    "ssh <alias>",
    "ssh $TARGET",
    "ssh user@host",
    "scp file user@host:/tmp",
    "cat <your-home>/.ssh/id",
    # not a secret
    "token: 12345678901234",
    "max_tokens: 4096",
    "token_file: /run/secrets/token-value",
    "password: required",
    "password: str = None",
    "secret: /run/secrets/db_secret_1",
    "token = os.environ['TOKEN']",
    "token = self.token_value",
    "token = fetch_token(1234, retries=3)",
    "tokenizer: gpt2-large",
    "password: not set yet",
    "secret_name: gitlab-token-v2",
    "api_key = settings.api_key2",
    "token_url: https://auth.example.com/oauth/token",
    # documentation / generic addresses
    "doc 192.0.2.15",
    "doc 198.51.100.7",
    "doc 203.0.113.250",
    "v6 doc 2001:db8::1",
    "loopback 127.0.0.1 and ::1",
    "bind 0.0.0.0:8080",
    "mask 255.255.255.0",
    "version 10.1.2",
    "version 1.2.3.4.5",
    "version 2.14.7.3 and pkg==2.14.7.3 and pkg>=2.14.7.3 release: 2.14.7.3",
    "v10.0.0.1",
    "time 12:30:45 and 08:15",
    "mac aa:bb:cc:dd:ee:ff",
    "rust std::string::String and a::b",
    "ref 999.1.1.1 invalid octet",
    # host names
    "curl http://host.docker.internal:8080",
    "svc.default.svc.cluster.local",
    "np.int(3) and dtype=np.int",
    "x = self.internal",
    "self.internal.value",
    "self.local = True",
    "CLAUDE.local.md and settings.local.json",
    "see https://docs.example.com/x and server.example.org",
    "host.test, box.invalid, my.example",
    "localhost and foo.localhost",
    "interpret as an integer or int32",
    # key paths / ssh prose
    "keys live in the ssh directory",
    "use ssh to reach the box",
    "SSH access is described elsewhere",
    "SSH (port 22) is needed",
    "ssh-keygen -t ed25519",
    "git clone git@github.com:org/repo.git",
    "ssh git@github.com",
    "git remote add o ssh://git@github.com/org/repo.git",
    "ssh://user@example.com/repo",
    "ssh -V",
    "scp ./a ./b",
    "C:\\Users\\<name>\\Documents",
    "~/.sshrc is not a key directory",
]


@pytest.mark.parametrize("line", NEGATIVE)
def test_negative(line):
    assert kinds(line) == []


@pytest.mark.parametrize(
    "line",
    [
        "resolver 8.8.8.8  <!-- skill-guard: ok (public resolver) -->",
        "password: hunter2hunter2 # SKILL-GUARD: OK",
        "ssh admin@pve-node1  # skill-guard:ok",
    ],
)
def test_ignore_marker_skips_the_line(line):
    assert kinds(line) == []


def test_ignore_marker_is_per_line():
    text = "resolver 8.8.8.8 skill-guard: ok\nresolver 9.9.9.9\n"
    assert guard.scan_text(text) == [(2, "public IPv4 address")]


def test_unicode_tricks_do_not_hide_a_value():
    assert "private IPv4 address" in kinds("host \uff11\uff10.0.0.1")           # full-width digits
    assert "private IPv4 address" in kinds("host 10.\u200b0.0.1")              # zero-width space


def test_line_numbers_follow_all_newline_styles():
    text = "ok\r\nok\rhost 10.0.0.1\n\nhost 192.168.0.9"
    assert [n for n, _ in guard.scan_text(text)] == [3, 5]


def test_several_kinds_on_one_line_are_all_reported_once():
    found = kinds("ssh admin@pve-node1 and 10.0.0.5 and 10.0.0.6")
    assert sorted(found) == ["SSH target", "private IPv4 address"]


def test_many_ssh_commands_on_one_line_stay_linear():
    import time

    for unit in ("ssh a ", "ssh -o x a ", "scp a:b ", "ssh u@h "):
        start = time.monotonic()
        guard.scan_text(unit * (200_000 // len(unit)))               # about 200 kB on one line
        assert time.monotonic() - start < 3, unit


def test_very_long_lines_do_not_stall():
    import time

    hostile = ["a." * 50000, "A" * 200000, "token" * 40000, "a://" * 30000, "a:" * 50000, "a@" * 50000,
               "ssh " + "-o " * 30000, "scp " + "a:b " * 30000,
               "ssh a " * 40000, "scp a:b " * 40000, "sudo ssh a@b " * 20000, "password:" * 20000, "10.0.0." * 20000]
    start = time.monotonic()
    guard.scan_text("\n".join(hostile))
    assert time.monotonic() - start < 5          # the quadratic URL pattern took 30 s on the first line


# ---------------------------------------------------------------------------
# repository behaviour
# ---------------------------------------------------------------------------


def _git(repo: Path, *args: str) -> None:
    subprocess.run(
        ["git", "-C", str(repo), "-c", "user.name=t", "-c", "user.email=t@example.com", *args],
        check=True, capture_output=True,
    )


@pytest.fixture
def repo(tmp_path):
    root = tmp_path / "repo"
    (root / "scripts").mkdir(parents=True)
    shutil.copy(_SCRIPT, root / "scripts" / _SCRIPT.name)
    _git(root, "init", "-q")
    return root


def _write(root: Path, rel: str, content: bytes | str) -> None:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content if isinstance(content, bytes) else content.encode())


def _run(cwd: Path, script: Path, *extra: str):
    return subprocess.run(
        [sys.executable, str(script), *extra], cwd=cwd, capture_output=True, text=True
    )


def test_clean_repo_exits_zero(repo):
    _write(repo, ".claude/skills/a/SKILL.md", "Use ssh admin@<host> with password: CHANGE_ME\n")
    _git(repo, "add", ".")
    result = _run(repo, repo / "scripts" / _SCRIPT.name)
    assert result.returncode == 0, result.stdout
    assert result.stdout == ""


def test_findings_exit_one_and_never_print_the_value(repo):
    secret_ip = "10.77.66.55"
    secret_pw = "Zq7!hunter2secretX"
    _write(repo, ".claude/skills/a/SKILL.md", f"line one\nhost {secret_ip}\npassword: {secret_pw}\n")
    _git(repo, "add", ".")
    result = _run(repo, repo / "scripts" / _SCRIPT.name)
    assert result.returncode == 1
    assert ".claude/skills/a/SKILL.md:2: private IPv4 address" in result.stdout
    assert ".claude/skills/a/SKILL.md:3: credential assignment" in result.stdout
    for value in (secret_ip, secret_pw, "hunter2"):
        assert value not in result.stdout + result.stderr


def test_only_the_claude_directory_is_scanned(repo):
    _write(repo, "docs/net.md", "host 10.0.0.1\n")
    _write(repo, ".claude/skills/a/SKILL.md", "fine\n")
    _git(repo, "add", ".")
    assert _run(repo, repo / "scripts" / _SCRIPT.name).returncode == 0


def test_untracked_but_not_ignored_files_are_scanned_and_ignored_ones_are_not(repo):
    _write(repo, ".gitignore", ".claude/**/*.local.md\n")
    _write(repo, ".claude/skills/a/notes.local.md", "host 10.0.0.1\n")           # ignored operator notes
    _write(repo, ".claude/skills/a/new.md", "host 10.0.0.2\n")                   # not added yet
    result = _run(repo, repo / "scripts" / _SCRIPT.name)
    assert result.returncode == 1
    assert "new.md:1: private IPv4 address" in result.stdout
    assert "notes.local.md" not in result.stdout


def test_works_from_any_directory(repo, tmp_path):
    _write(repo, ".claude/skills/a/SKILL.md", "host 10.0.0.1\n")
    _git(repo, "add", ".")
    script = repo / "scripts" / _SCRIPT.name
    (repo / "docs" / "deep").mkdir(parents=True)
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    for cwd in (repo, repo / "docs" / "deep", elsewhere, Path("/")):
        result = _run(cwd, script)
        assert result.returncode == 1, (cwd, result.stdout, result.stderr)
        assert ".claude/skills/a/SKILL.md:1: private IPv4 address" in result.stdout


def test_non_utf8_file_is_scanned_not_skipped(repo):
    _write(repo, ".claude/skills/a/latin1.md", b"caf\xe9 note\nhost 10.0.0.1 \xff\xfe\n")
    _write(repo, ".claude/skills/a/blob.bin", b"\x00\x01\x02 token=Zq7hunter2secretX\n\xff\xff")
    _git(repo, "add", ".")
    result = _run(repo, repo / "scripts" / _SCRIPT.name)
    assert result.returncode == 1
    assert "latin1.md:2: private IPv4 address" in result.stdout
    assert "blob.bin:1: credential assignment" in result.stdout


@pytest.mark.parametrize("encoding", ["utf-16", "utf-16-le", "utf-16-be"])
def test_utf16_files_are_decoded(repo, encoding):
    _write(repo, ".claude/skills/a/wide.md", "see host 10.0.0.1\n".encode(encoding))
    _git(repo, "add", ".")
    result = _run(repo, repo / "scripts" / _SCRIPT.name)
    assert result.returncode == 1
    assert "wide.md:1: private IPv4 address" in result.stdout


def test_utf8_bom_is_ignored(repo):
    _write(repo, ".claude/skills/a/bom.md", b"\xef\xbb\xbfhost 10.0.0.1\n")
    _git(repo, "add", ".")
    assert "bom.md:1: private IPv4 address" in _run(repo, repo / "scripts" / _SCRIPT.name).stdout


def test_symlink_target_text_is_scanned(repo):
    (repo / ".claude" / "skills").mkdir(parents=True)
    (repo / ".claude" / "skills" / "link").symlink_to("/home/alice/.ssh/id_rsa")
    _git(repo, "add", ".")
    result = _run(repo, repo / "scripts" / _SCRIPT.name)
    assert "link:1: SSH key path" in result.stdout


def test_unreadable_file_is_a_finding(repo):
    import os

    _write(repo, ".claude/skills/a/locked.md", "fine\n")
    _git(repo, "add", ".")
    path = repo / ".claude" / "skills" / "a" / "locked.md"
    path.chmod(0)
    try:
        if os.access(path, os.R_OK):
            pytest.skip("running as a user that ignores file modes")
        result = _run(repo, repo / "scripts" / _SCRIPT.name)
    finally:
        path.chmod(0o644)
    assert result.returncode == 1
    assert "locked.md: unreadable file" in result.stdout


def test_outside_a_git_repository_it_fails_closed(tmp_path):
    lone = tmp_path / "lone" / "scripts"
    lone.mkdir(parents=True)
    shutil.copy(_SCRIPT, lone / _SCRIPT.name)
    result = _run(tmp_path, lone / _SCRIPT.name)
    assert result.returncode == 2
    assert "refusing to pass" in result.stdout


def test_missing_scope_directory_is_clean(repo):
    assert _run(repo, repo / "scripts" / _SCRIPT.name).returncode == 0


def test_main_accepts_an_explicit_root(repo):
    _write(repo, ".claude/a.md", "host 192.168.4.4\n")
    _git(repo, "add", ".")
    lines: list[str] = []
    assert guard.main(["--root", str(repo)], out=lines.append) == 1
    assert lines[0] == ".claude/a.md:1: private IPv4 address"


def test_the_script_does_not_name_a_real_internal_domain():
    """The guard is public: its patterns stay generic (no owner-specific domain, no real address).

    The name is assembled from pieces so that this file does not contain it either.
    """
    forbidden = ["fam" + "-" + "fes" + "er", "fes" + "er"]
    for source in (_SCRIPT, Path(__file__)):
        text = source.read_text().lower()
        assert not [name for name in forbidden if name in text], source.name


def test_the_repository_skills_are_clean():
    root = Path(__file__).resolve().parents[1]
    if not (root / ".git").exists():
        pytest.skip("not a git checkout")
    assert guard.scan_repo(root) == []
