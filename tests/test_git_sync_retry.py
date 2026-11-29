"""Repo sync: transient network errors are retried with backoff, permanent ones are not."""
import asyncio
import json
from unittest.mock import MagicMock

import pytest

from iac_plugin.app.controller import git_retry
from iac_plugin.app.controller.engine import DeploymentEngine

TRANSIENT = ("fatal: unable to access 'https://git.example.com/x.git/': "
             "Failed to connect to git.example.com port 443 after 21 ms: Could not connect to server")


def _engine(replies, sleeps):
    """Engine whose core git service answers with ``replies`` in order."""
    eng = DeploymentEngine.__new__(DeploymentEngine)
    eng.pending_syncs = {}
    eng.ctx = MagicMock()
    eng.ctx.get_secret = lambda key: json.dumps({"url": "https://git.example.com/x.git", "token_key": ""}) \
        if key == "repo_iac_controller_config" else None
    queue = list(replies)
    eng.emits = 0

    def emit(topic, payload):
        if topic == "git:sync":
            eng.emits += 1
            reply = queue.pop(0)
            asyncio.get_running_loop().create_task(
                eng._on_git_status({**reply, "request_id": payload["request_id"]}))

    eng.ctx.emit = emit
    return eng


@pytest.fixture
def sleeps(monkeypatch):
    calls = []

    async def fake_sleep(delay):
        calls.append(delay)

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    for var in ("ATTEMPTS", "BASE_SECONDS", "MAX_SECONDS"):
        monkeypatch.delenv(f"PLUGIN_IAC_ORCHESTRATOR_GIT_SYNC_RETRY_{var}", raising=False)
    return calls


def _run(eng):
    return asyncio.run(eng.execute_git_sync("iac_controller"))


def test_transient_then_success(sleeps):
    err = {"repo_id": "iac_controller", "status": "error", "error": TRANSIENT}
    eng = _engine([err, err, {"repo_id": "iac_controller", "status": "synced"}], sleeps)
    assert _run(eng) is True
    assert eng.emits == 3
    assert sleeps == [10.0, 20.0]


def test_permanent_error_fails_immediately(sleeps):
    eng = _engine([{"repo_id": "iac_controller", "status": "error",
                    "error": "fatal: Authentication failed for 'https://git.example.com/x.git/'"}], sleeps)
    assert _run(eng) is False
    assert eng.emits == 1
    assert sleeps == []


def test_retries_exhausted(sleeps):
    err = {"repo_id": "iac_controller", "status": "error", "error": TRANSIENT}
    eng = _engine([err] * 5, sleeps)
    assert _run(eng) is False
    assert eng.emits == 5
    assert sleeps == [10.0, 20.0, 40.0, 60.0]


def test_attempts_configurable(sleeps, monkeypatch):
    monkeypatch.setenv("PLUGIN_IAC_ORCHESTRATOR_GIT_SYNC_RETRY_ATTEMPTS", "2")
    err = {"repo_id": "iac_controller", "status": "error", "error": TRANSIENT}
    eng = _engine([err] * 2, sleeps)
    assert _run(eng) is False
    assert eng.emits == 2


@pytest.mark.parametrize("msg", [
    "fatal: unable to access 'u': Could not resolve host: git.example.com",
    "error: RPC failed; HTTP 502 curl 22 The requested URL returned error: 502",
    "fatal: early EOF",
    "fatal: unable to access 'u': Connection refused",
])
def test_transient_classification(msg):
    assert git_retry.is_transient_git_error(msg)


@pytest.mark.parametrize("msg", [
    "", None, "fatal: repository 'u' not found",
    "remote: HTTP Basic: Access denied",
    "fatal: detected dubious ownership in repository",
    "error: Your local changes would be overwritten by merge",
])
def test_permanent_classification(msg):
    assert not git_retry.is_transient_git_error(msg)
