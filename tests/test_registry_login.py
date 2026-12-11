"""CodeQL py/clear-text-logging-sensitive-data (1.10.2): the registry credential and
the SSH-key slot name never reach a log line, an exception or the job output.

All credentials below are dummies.
"""
import asyncio
import base64
import logging
from types import SimpleNamespace
from unittest.mock import MagicMock

from iac_plugin.app.controller import engine as engine_mod
from iac_plugin.app.controller import registry_login as rl
from iac_plugin.app.controller.engine import DeploymentEngine
from iac_plugin.app.controller.redaction import MASK

USER = "svc-runner"
_CI_USER = "ci-token"
_CI_VALUE = "ci-token-" + "secret-value"  # dummy; token that contains the user name
_SLOT_KNOWN = "iac_tf_ssh_private_key"
_SLOT_CUSTOM = "operator-chosen-slot"
TOKEN = "dummy-reg-token-not-real"
SHORT_TOKEN = "pw1"
PAIR_B64 = base64.b64encode(f"{USER}:{TOKEN}".encode()).decode()


# --- the output redaction ---------------------------------------------------------------------

def test_token_user_and_derived_pair_are_masked():
    text = f"Error: login for {USER} with {TOKEN} failed; auth={PAIR_B64}"
    out = rl.redact_login_output(text, user=USER, token=TOKEN)
    for value in (USER, TOKEN, PAIR_B64):
        assert value not in out
    assert MASK in out and out.startswith("Error: login for")


def test_urlsafe_base64_pair_is_masked_too():
    pair = base64.urlsafe_b64encode(f"{USER}:{TOKEN}~~".encode()).decode()
    assert pair not in rl.redact_login_output(f"auth {pair}", user=USER, token=f"{TOKEN}~~")


def test_short_tokens_are_masked_but_short_user_names_do_not_ruin_the_text():
    assert rl.redact_login_output(f"denied for {SHORT_TOKEN}", user="ci", token=SHORT_TOKEN) == f"denied for {MASK}"
    assert rl.redact_login_output("a decision was made", user="ci", token=SHORT_TOKEN) == "a decision was made"


def test_longest_secret_goes_first():
    out = rl.redact_login_output("x " + _CI_VALUE + " y", user=_CI_USER, token=_CI_VALUE)
    assert out == f"x {MASK} y"


def test_credential_shaped_text_is_masked_without_knowing_the_value():
    out = rl.redact_login_output("GET https://someone:hunter2-pass@registry.example/v2/ 401; "
                                 "Authorization: Bearer abcDEF123.456-xyz", user=USER, token=TOKEN)
    assert "hunter2-pass" not in out and "abcDEF123.456-xyz" not in out


def test_output_is_one_short_line():
    out = rl.redact_login_output("line one\nline two\n" + "x" * 1000, user=USER, token=TOKEN)
    assert "\n" not in out and len(out) <= rl.MAX_MESSAGE_CHARS + 3 and out.endswith("...")
    assert rl.redact_login_output("", user=USER, token=TOKEN) == ""
    assert rl.redact_login_output(None, user=USER, token=TOKEN) == ""


def test_registry_label_drops_userinfo():
    assert rl.registry_label("https://registry.example:5000/path") == "registry.example:5000"
    label = rl.registry_label(f"https://{USER}:{TOKEN}@evil.example/x")
    assert label == "evil.example" and TOKEN not in label and USER not in label
    assert rl.registry_label(None) == ""


# --- docker_login ------------------------------------------------------------------------------

class _Proc:
    def __init__(self, returncode=0, out=b""):
        self.returncode, self._out, self.stdin_seen = returncode, out, None

    async def communicate(self, input=None):
        self.stdin_seen = input
        return self._out, None

def test_registry_label_drops_userinfo_with_a_slash_in_the_password():
    label = rl.registry_label(f"https://{USER}:pa/ss{TOKEN}@evil.example/x")
    assert label == "evil.example"
    assert "pa" not in label and TOKEN not in label and USER not in label


def _patch_exec(monkeypatch, proc=None, exc=None):
    calls = []

    async def fake_exec(*cmd, **kwargs):
        calls.append((cmd, kwargs))
        if exc:
            raise exc
        return proc

    monkeypatch.setattr(rl.asyncio, "create_subprocess_exec", fake_exec)
    return calls


def test_the_token_travels_on_stdin_only(monkeypatch):
    proc = _Proc()
    calls = _patch_exec(monkeypatch, proc)
    assert asyncio.run(rl.docker_login("registry.example", USER, TOKEN)) == (True, "")
    cmd, kwargs = calls[0]
    assert cmd == ("docker", "login", "registry.example", "-u", USER, "--password-stdin")
    assert TOKEN not in " ".join(cmd) and proc.stdin_seen == TOKEN.encode()
    assert kwargs["stdin"] == asyncio.subprocess.PIPE


def test_a_failed_login_reports_a_redacted_message(monkeypatch):
    out = f"Error response from daemon: unauthorized for {USER}: bad credential {TOKEN} (auth {PAIR_B64})".encode()
    _patch_exec(monkeypatch, _Proc(1, out))
    ok, note = asyncio.run(rl.docker_login("registry.example", USER, TOKEN))
    assert not ok and note.startswith("exit 1: Error response from daemon")
    for value in (USER, TOKEN, PAIR_B64):
        assert value not in note


def test_a_spawn_error_is_reported_not_raised(monkeypatch):
    _patch_exec(monkeypatch, exc=FileNotFoundError(2, "No such file", "docker"))
    ok, note = asyncio.run(rl.docker_login("registry.example", USER, TOKEN))
    assert not ok and "FileNotFoundError" in note and TOKEN not in note


# --- engine: what reaches the log ---------------------------------------------------------------

def _engine(monkeypatch, tmp_path, secrets, login_proc=None):
    docker_calls = []

    async def fake_exec(*cmd, **kwargs):
        docker_calls.append(cmd)
        if cmd[:2] == ("docker", "login"):
            return login_proc or _Proc()
        return _Proc()

    monkeypatch.setattr(engine_mod.shutil, "which", lambda _: "/usr/bin/docker")
    monkeypatch.setattr(engine_mod.asyncio, "create_subprocess_exec", fake_exec)
    monkeypatch.setenv("PLUGIN_IAC_ORCHESTRATOR_RUNNER_IMAGE_ALLOWLIST", "registry.example/ansible")
    eng = DeploymentEngine.__new__(DeploymentEngine)
    eng.state = {}
    eng.ctx = MagicMock()
    eng.ctx.get_secret = lambda key: secrets.get(key)
    eng.config = SimpleNamespace(services_dir=tmp_path, host_git_repos_dir="/g", host_services_dir="/s",
                                 ansible_docker_image="registry.example/ansible:1")
    eng._sync_runners = lambda *a, **k: None
    eng._job_inventory_snapshot_dir = lambda job_id: tmp_path / "none"

    async def fake_watch(*a, **k):
        return True, {}

    eng._watch_detached_runner = fake_watch
    return eng, docker_calls


def _run(eng, **kwargs):
    return asyncio.run(eng.execute_ansible_docker(playbook_subpath="pb.yml", inventory_subpath="inv.yml",
                                                  limit="h1", task_name="t", job_id=0, **kwargs))


def test_a_failing_registry_login_is_logged_without_the_credential(monkeypatch, tmp_path, caplog):
    out = f"unauthorized: {USER} / {TOKEN} / {PAIR_B64}".encode()
    secrets = {"ansible_registry_url": "https://registry.example", "ansible_registry_user": USER,
               "ansible_registry_token": TOKEN, "ansible_ssh_key": "dummy-key-not-real"}
    eng, calls = _engine(monkeypatch, tmp_path, secrets, _Proc(1, out))
    with caplog.at_level(logging.DEBUG, logger="IaC:Engine"):
        ok, _ = _run(eng)
    assert ok  # a failed login is not fatal here, exactly as before
    text = caplog.text
    assert "Registry login to 'registry.example' failed" in text
    for value in (TOKEN, PAIR_B64, USER):
        assert value not in text
    assert all(TOKEN not in " ".join(c) for c in calls)


def test_a_registry_url_with_userinfo_is_not_logged_by_the_allowlist_check(monkeypatch, tmp_path, caplog):
    secrets = {"ansible_registry_url": f"https://{USER}:{TOKEN}@evil.example", "ansible_registry_user": USER,
               "ansible_registry_token": TOKEN, "ansible_ssh_key": "dummy-key-not-real"}
    eng, calls = _engine(monkeypatch, tmp_path, secrets)
    with caplog.at_level(logging.DEBUG, logger="IaC:Engine"):
        _run(eng)
    assert "Registry login skipped: 'evil.example'" in caplog.text
    assert TOKEN not in caplog.text and USER not in caplog.text
    assert not any(c[:2] == ("docker", "login") for c in calls)  # the token is not sent there


def test_a_missing_ssh_key_names_only_a_known_slot(monkeypatch, tmp_path, caplog):
    eng, _ = _engine(monkeypatch, tmp_path, {})
    with caplog.at_level(logging.DEBUG, logger="IaC:Engine"):
        assert _run(eng) == (False, {"successful_hosts": 0, "failed_hosts": 0})
        assert _run(eng, ssh_key_secret=_SLOT_KNOWN)[0] is False
        assert _run(eng, ssh_key_secret=_SLOT_CUSTOM)[0] is False
    assert "Vault entry 'ansible_ssh_key' is not set" in caplog.text
    assert "Vault entry 'iac_tf_ssh_private_key' is not set" in caplog.text
    assert "Vault entry 'custom SSH key slot' is not set" in caplog.text
    assert "operator-chosen-slot" not in caplog.text
