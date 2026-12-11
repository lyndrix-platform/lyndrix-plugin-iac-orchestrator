import asyncio
import contextlib
import contextvars
import json
import sys
import os
import logging
import shutil
import time
import uuid
import yaml
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from pathlib import Path

from deepdiff import DeepDiff
import re

from core.api import maintenance as mw

from ...stages.base import BaseStage
from .utils import StageResult, JobFileLogBridge, current_job_id as _job_id_ctxvar
from .queue import JobLogWriter, DuplicateJob
from .reconcile_store import ReconcileStore
from . import maintenance_resolver as mres
from .public_projection import public_names, public_scalar, public_terraform, public_url, scrub
from .config import allowed_registry_hosts, registry_host
from .settings_schema import resolve_credential
from .offloop import CoalescedWriter, off_loop
from . import branch_policy, plan_binding
from .subprocess_env import generator_env, render_env
from .runner_output import RunnerOutputParser
from .redaction import SecretRedactor, secret_values_of
from .registry_login import docker_login, registry_label
from ...stages.git import (
    SyncRepoStage,
    PublishInventoryStateStage,
    CloneServiceRepoStage,
    SyncAllServicesStage
)
from ...stages.ansible import (
    AnsiblePlaybookStage,
    AsyncBulkRolloutStage,
    ServiceDeployStage,
    service_rollout_selector
)
from ...stages.rules import DynamicRuleExecutionStage
from ...stages.service_diff import DEFAULT_EXCLUDE_SERVICES, is_excluded, normalize_service_names

log = logging.getLogger("IaC:Engine")

#: Vault entries the pipeline uses as the SSH identity of an Ansible run. A missing
#: one is logged by this label (a literal from here, not the argument), see
#: ``DeploymentEngine.execute_ansible_docker``.
_SSH_KEY_SLOT_LABELS = {
    "ansible_ssh_key": "ansible_ssh_key",
    "iac_tf_ssh_private_key": "iac_tf_ssh_private_key",
}

# --- PIPELINE NOTIFICATION HELPERS ---
_PIPELINE_LABELS = {
    "single_service":       "Service Deploy",
    "host_provision":       "Host Provisioning",
    "rollout":              "Full Service Rollout",
    "adopt_host":           "Adopt Host",
    "infra_plan":           "Infrastructure Plan (Check Env)",
    "infra_apply":          "Infrastructure Deploy",
    "init_host":            "Host Init (Terraform)",
    "state_check":          "State Check",
    "bootstrap_compliance": "Compliance Bootstrap",
    "compliance":           "Compliance",
    "connectivity":         "Connectivity Test",
}


def _pipeline_label(pipeline_type: str) -> str:
    return _PIPELINE_LABELS.get(pipeline_type, pipeline_type)


def _pipeline_label_with_target(pipeline_type: str, payload: dict) -> str:
    """Base label plus the thing it acts on, e.g. 'Host Init docker-devops',
    'Service Deploy aac-traefik', 'Full Rollout onprem'. Falls back to the bare
    label when there is no specific target (e.g. a global rollout)."""
    base = _pipeline_label(pipeline_type)
    limit = str(payload.get("limit") or "").strip()
    if limit.lower() == "all":
        limit = ""
    target = str(payload.get("host_name") or payload.get("service_name") or limit or "").strip()
    return f"{base} {target}" if target else base


def _payload_dry_run(payload: dict) -> bool:
    """True when the job payload explicitly asks for a dry-run (``dry_run``).

    Accepts bools and the usual string spellings from webhooks/CI variables.
    """
    raw = (payload or {}).get("dry_run")
    if isinstance(raw, str):
        return raw.strip().lower() in {"1", "true", "yes", "on"}
    return bool(raw)


def _fmt_duration(secs: int) -> str:
    if secs < 60:
        return f"{secs}s"
    return f"{secs // 60}m {secs % 60}s"


def _build_started_fields(job_id, pipeline_type, p, started_at) -> list[dict]:
    fields = [
        {"name": "Job",     "value": f"#{job_id}", "inline": True},
        {"name": "Type",    "value": _pipeline_label(pipeline_type), "inline": True},
        {"name": "Trigger", "value": "Manual" if p.get("manual") else "Webhook", "inline": True},
    ]
    if p.get("service_name"):
        fields.append({"name": "Service", "value": str(p["service_name"]), "inline": True})
    if p.get("service_branch"):
        fields.append({"name": "Branch",  "value": str(p["service_branch"]), "inline": True})
    if p.get("host_name"):
        fields.append({"name": "Host",    "value": str(p["host_name"]), "inline": True})
    fields.append({"name": "Status", "value": "🔄 Running…", "inline": False})
    return fields


def _build_success_fields(job_id, pipeline_type, p, duration_secs) -> list[dict]:
    fields = [
        {"name": "Job",      "value": f"#{job_id}", "inline": True},
        {"name": "Type",     "value": _pipeline_label(pipeline_type), "inline": True},
        {"name": "Duration", "value": _fmt_duration(duration_secs), "inline": True},
    ]
    if p.get("service_name"):
        fields.append({"name": "Service", "value": str(p["service_name"]), "inline": True})
    if p.get("service_branch"):
        fields.append({"name": "Branch",  "value": str(p["service_branch"]), "inline": True})
    if p.get("host_name"):
        fields.append({"name": "Host",    "value": str(p["host_name"]), "inline": True})
    fields.append({"name": "Status", "value": "✅ Completed successfully", "inline": False})
    return fields


def _build_failed_fields(job_id, pipeline_type, p, duration_secs, error_detail) -> list[dict]:
    fields = [
        {"name": "Job",      "value": f"#{job_id}", "inline": True},
        {"name": "Type",     "value": _pipeline_label(pipeline_type), "inline": True},
        {"name": "Duration", "value": _fmt_duration(duration_secs), "inline": True},
    ]
    if p.get("service_name"):
        fields.append({"name": "Service", "value": str(p["service_name"]), "inline": True})
    if p.get("service_branch"):
        fields.append({"name": "Branch",  "value": str(p["service_branch"]), "inline": True})
    if p.get("host_name"):
        fields.append({"name": "Host",    "value": str(p["host_name"]), "inline": True})
    fields.append({"name": "Status", "value": "❌ Failed", "inline": False})
    if error_detail:
        fields.append({"name": "Error", "value": f"```{str(error_detail)[:250]}```", "inline": False})
    return fields


# --- TASK CLASS FOR MULTI-TASK JOB TRACKING ---
class PipelineTask:
    """Represents a named task within a job, containing multiple stages."""
    def __init__(self, task_num: int, task_name: str, task_label: str, stages: list):
        self.task_num = task_num
        self.task_name = task_name
        self.task_label = task_label
        self.stages = stages
        self.start_time = None
        self.end_time = None
        self.status = "pending"
        self.error = None
    
    def get_duration_ms(self) -> int:
        if self.start_time and self.end_time:
            return int((self.end_time - self.start_time) * 1000)
        return 0

class ContainerStateUnknown(RuntimeError):
    """Docker did not answer (listing failed or timed out, removal failed): which
    runner containers exist on this host is UNKNOWN — never "none" (review C1)."""


class JobParked(Exception):
    """Raised by :class:`MaintenancePolicyStage` after it parked the job as SCHEDULED:
    ``run_pipeline`` stops without a terminal status (the row is already SCHEDULED)."""

    def __init__(self, not_before: datetime, reason: str):
        super().__init__(reason)
        self.not_before = not_before
        self.reason = reason


# --- LOCAL STAGE DEFINITIONS ---
class NativeGenerateStage:
    def __init__(self):
        self.name = "Native Artifact Generation"
    async def run(self, engine, context: dict) -> StageResult:
        try:
            await engine._generate_inventory_and_snapshot(context.get("job_id", 0))
            # Order matters (maintenance windows, 1.6): the Entity-Registry ci_ids are
            # fetched first (hosts + services, inside emit_iac_inventory_updated), the
            # monitoring sync then carries them, and the effective maintenance windows
            # are published last — they reference the same ci_ids.
            await engine.emit_iac_inventory_updated()
            await engine.emit_monitoring_inventory_sync()
            await engine.publish_maintenance()
            return StageResult(True, "Native artifacts generated.")
        except Exception as e:
            return StageResult(False, f"Native generation failed: {e}")


class MaintenancePolicyStage(BaseStage):
    """Decide **in the job, on the runner** whether a service deploy runs now, is
    parked until its maintenance window, or runs now with a warning (plugin 1.6,
    ``plan-iac-orchestrator.md`` §4; decisions B, C, H).

    Runs right after ``CloneServiceRepoStage`` so the fresh ``service.yml`` is on disk.

    1. Target hosts = controller hosts that have the service — own ``services[]`` or
       through a profile (branch ``dev``/``*-dev``/``test`` narrows the stage). The
       strictest host decides (``mres.service_policy``): one ``window`` host is
       enough to make the deploy wait.
    2. Policy applies only to webhook/CI triggers (``policy_applies``). ``force``
       (run now, promoted job) and UI deploys skip the evaluation.
    3. ``deploy_policy: window`` and not inside a window → park as SCHEDULED until the
       next window start within ``maintenance_schedule_horizon_days`` and raise
       :class:`JobParked`. That also holds for a SCHEDULED job that is due but could
       not start before its window closed (runner down, backlog): it waits for the
       next window instead of deploying in business hours (audit OC-13). A job that
       cannot be parked FAILS — it is never deployed outside its window because the
       bookkeeping failed. No window within the horizon (or none defined at all) →
       warning, deploy now **and** emit ``maintenance:window_missing`` (decision H; only
       when the service has a CI and the setting is on — ITSM opens a task from it).
    4. Every deploy that proceeds announces a maintenance override for the service
       and host CIs it touches (``maintenance_deploy_marks_maintenance``, decision B);
       ``run_pipeline`` ends it on every terminal path.
    """

    def __init__(self, service_name: str, branch: str, payload: dict, *, clock=None):
        super().__init__(f"Maintenance Policy: {service_name}")
        self.service_name = str(service_name or "").strip().lower()
        self.branch = str(branch or "main")
        self.payload = payload or {}
        self.clock = clock or mw.utcnow

    def _stage_hint(self) -> str | None:
        """The stage a branch implies (mirrors SingleServiceStrategy's target group)."""
        if self.branch == "dev" or self.branch.endswith("-dev"):
            return "dev"
        if self.branch == "test":
            return "test"
        return None

    async def run(self, engine, context: dict) -> StageResult:
        job_id = int(context.get("job_id") or 0)
        now = self.clock()
        cfg = engine.config
        controller_root = engine.base_git_dir / "iac_controller"
        svc = self.service_name

        async def setting(name: str):
            # The maintenance settings live in Vault (sync hvac round trip).
            return await off_loop(getattr, cfg, name)

        # 1. Target hosts (controller is the SSoT; the branch only narrows the stage).
        hint = self._stage_hint()
        targets = await off_loop(mres.find_service_hosts, controller_root, svc, stage=hint)
        if not targets and hint:
            targets = await off_loop(mres.find_service_hosts, controller_root, svc)
        # A host-limited job (service_reconcile ``target_hosts``, 1.8) touches only those
        # hosts — evaluate the policy and the override for them, not for the whole service.
        wanted = {str(h).strip().lower() for h in (self.payload.get("target_hosts") or []) if str(h).strip()}
        if wanted:
            narrowed = [t for t in targets if str(t[2]).lower() in wanted]
            if narrowed:
                targets = narrowed
        if not targets:
            log.info(f"[MAINTENANCE] No controller host lists service '{svc}' — no deploy policy, no override.")
            return StageResult(True, "No target host in the controller — maintenance policy skipped")

        services = await off_loop(mres.scan_service_ymls, [engine.config.services_dir])
        items: list[dict] = []
        for site, stage in sorted({(s, st) for s, st, _ in targets}):
            tree = await off_loop(mres.load_tree, controller_root, site, stage)
            items.extend(mres.resolve(site, stage, tree, services, getattr(engine, "_ci_map", None) or {},
                                      include_hypervisors=False))
        decision = mres.service_policy(items, svc, [h for _, _, h in targets])
        context["maintenance_decision"] = decision
        for note in decision.notes:
            log.warning(f"[MAINTENANCE] {note}")

        # 2./3. Policy.
        sched = None
        if engine.queue is not None and job_id:
            sched = await off_loop(engine.queue.job_schedule, job_id)
        due = bool(sched and sched.get("not_before") and sched["not_before"] <= now)
        message = "deploying now"
        if not mres.policy_applies(self.payload):
            why = "force / run now" if self.payload.get("force") else f"trigger '{self.payload.get('trigger') or 'ui'}'"
            log.info(f"[MAINTENANCE] {why} — deploy policy not applied, deploying now.")
        elif decision.deploy_policy == "window":
            current = mw.current_interval(decision.schedules, now) if decision.schedules else None
            if current is not None and due:
                log.info(f"[MAINTENANCE] Scheduled deployment is due (not_before {mw.iso(sched['not_before'])}) "
                         f"and the window is open until {mw.iso(current.end)} — running.")
                message = "scheduled window reached, deploying"
            elif current is not None:
                log.info(f"[MAINTENANCE] Inside maintenance window of {svc} @ {decision.host} "
                         f"until {mw.iso(current.end)} — deploying now.")
                message = f"inside maintenance window until {mw.iso(current.end)}"
            else:
                horizon_days = int(await setting("maintenance_schedule_horizon_days"))
                nxt = (mw.next_start(decision.schedules, now, horizon=timedelta(days=horizon_days))
                       if decision.schedules else None)
                if nxt is not None:
                    if due:
                        # Due, but no runner started it while the window was open
                        # (runner down or hung, every slot busy): the window is the
                        # agreement — wait for the next one.
                        reason = (f"missed its window (due since {mw.iso(sched['not_before'])}, the window had "
                                  f"closed before the deploy could start) — next window of {svc} @ "
                                  f"{decision.host} opens {mw.iso(nxt)}")
                        log.warning(f"[MAINTENANCE] Scheduled deployment {reason}.")
                    else:
                        reason = (f"deploy_policy window — next window of {svc} @ {decision.host} "
                                  f"opens {mw.iso(nxt)}")
                    parked = False
                    if engine.queue is not None and job_id:
                        parked = await off_loop(
                            engine.queue.park, job_id, not_before=nxt, window_ci_ids=decision.ci_ids,
                            reason=reason, instance_id=getattr(engine.ctx, "instance_id", None),
                        )
                    if parked:
                        raise JobParked(nxt, reason)
                    # Never "deploy now" because the bookkeeping failed: that is a
                    # deploy outside the agreed window (it used to be one).
                    return StageResult(False, f"The deploy could not be parked for its maintenance window "
                                              f"({reason}) — it was NOT deployed outside the window. "
                                              "Re-trigger it (a deploy from the UI runs at once).")
                else:
                    log.warning(
                        f"[MAINTENANCE] deploy_policy is 'window' for {svc} @ {decision.host} but no "
                        f"maintenance window lies within {horizon_days} days — deploying NOW. Define a "
                        f"window in service.yml or the iac-controller (maintenance / maintenance_default)."
                    )
                    message = f"no maintenance window within {horizon_days} days — deployed at once (warning)"
                    if not await setting("maintenance_report_missing_window"):
                        log.info("[MAINTENANCE] window_missing report disabled by setting.")
                    elif not decision.service_ci_id:
                        log.info("[MAINTENANCE] Service has no CI id (Entity Registry absent) — no window_missing event.")
                    else:
                        engine.ctx.emit(mw.TOPIC_WINDOW_MISSING, mres.window_missing_payload(
                            decision, job_id=job_id, horizon_days=horizon_days, now=now))
        elif due:
            # Parked under "window", but the policy is a different one by now.
            log.info(f"[MAINTENANCE] Scheduled deployment is due (not_before {mw.iso(sched['not_before'])}), "
                     f"deploy_policy is '{decision.deploy_policy}' now — running.")
            message = "scheduled window reached, deploying"
        else:
            log.info(f"[MAINTENANCE] deploy_policy '{decision.deploy_policy}' for {svc} @ {decision.host} — deploying now.")

        # 4. Override: every executed deploy restarts containers → mark maintenance.
        marks_maintenance = bool(await setting("maintenance_deploy_marks_maintenance"))
        if marks_maintenance and decision.ci_ids and job_id and engine.queue is not None:
            override_id = f"iac-job-{job_id}"
            engine.ctx.emit(mw.TOPIC_OVERRIDE_STARTED, mres.override_started_payload(
                override_id, decision.ci_ids, reason=f"IaC deploy of {svc} (job #{job_id})", now=now,
                max_override_minutes=int(await setting("maintenance_max_override_minutes")),
                linger_minutes=int(await setting("maintenance_linger_minutes")),
            ))
            await off_loop(engine.queue.set_override, job_id, override_id, decision.ci_ids)
            context["override_id"] = override_id
            log.info(f"[MAINTENANCE] Override {override_id} started for {len(decision.ci_ids)} CI(s).")
        elif marks_maintenance and not decision.ci_ids:
            log.info("[MAINTENANCE] No CI ids for the target hosts (Entity Registry absent) — no override event.")
        return StageResult(True, f"Maintenance policy '{decision.deploy_policy}': {message}")


class BranchPolicyStage(BaseStage):
    """The runner's check of branch → target (audit OS-05): the catalog was just
    synced, so this is the authoritative one — the check at trigger time may
    have had an older snapshot, or none. A branch that is neither the service's
    production branch nor a dev/test branch is not cloned and not deployed."""

    def __init__(self, payload: dict):
        super().__init__(f"Branch Policy: {payload.get('service_name')}")
        self.payload = payload or {}

    async def run(self, engine, context: dict) -> StageResult:
        try:
            policy = await off_loop(branch_policy.load, engine.base_git_dir)
        except Exception as exc:
            return StageResult(False, f"The service catalog could not be read ({exc}) — the branch cannot be "
                                      "checked, nothing was deployed.")
        if policy is None:
            # No catalog at all: there is nothing a branch could be measured by
            # (and CloneServiceRepoStage falls back to its default URL, as before).
            log.warning("Branch policy: no service catalog in the iac-controller checkout — not checked.")
            return StageResult(True, "No service catalog — branch policy not checked")
        refused = branch_policy.violation(policy, self.payload)
        if refused:
            return StageResult(False, f"Refused: {refused}. Nothing was cloned or deployed.")
        stage = branch_policy.stage_of(policy, self.payload.get("service_name"),
                                       self.payload.get("service_branch") or "main")
        return StageResult(True, f"Branch allowed ({stage})")


class StatePrepareStage:
    """Shared pipeline prefix — sync the core repos, generate, optionally publish —
    run as ONE critical section under ``engine._state_publish_lock``.

    Each child is still logged as its own ``--- STAGE`` line. The lock makes the
    sequence atomic per instance: no other pipeline can reset inventory_state or
    move iac_controller between this run's generation and its commit.
    """

    def __init__(self, stages: list):
        self.name = "Prepare State (sync · generate · publish)"
        self.stages = stages

    async def run(self, engine, context: dict) -> StageResult:
        async with engine._state_publish_lock:
            for stage in self.stages:
                log.info(f"--- STAGE: {stage.name} ---")
                res = await stage.run(engine, context)
                if not res.success:
                    return StageResult(False, f"{stage.name}: {res.message}")
        return StageResult(True, "State prepared.")


class TerraformProvisionStage(BaseStage):
    def __init__(self, host_name: str):
        super().__init__(f"Terraform Provision: {host_name or 'unknown-host'}")
        self.host_name = str(host_name or "").strip()

    async def run(self, engine, context: dict) -> StageResult:
        if not self.host_name:
            return StageResult(False, "Missing host_name for host_provision pipeline.")
        payload = context.get("payload") or {}
        force_apply = bool(payload.get("approve"))
        success, data = await engine.execute_terraform_provision(
            host_name=self.host_name,
            job_id=context.get("job_id", 0),
            force_apply=force_apply,
            adopt_existing=bool(payload.get("adopt_existing")),
            dry_run=bool(context.get("dry_run")),
        )
        # Tell downstream stages whether a fresh container was actually (re)created,
        # so a complete reinstall can invalidate stale per-host state before rollout.
        if isinstance(data, dict):
            context["container_created"] = bool(data.get("container_created"))
        msg = "Terraform provisioning completed." if success else "Terraform provisioning failed."
        return StageResult(success, msg, data=data)


class TerraformAdoptStage(BaseStage):
    """Adopt an already-existing CT into Terraform state: imports it (guarded) and
    then plans to verify — never applies. Brings a live, manually-created container
    under management so the next plan reconciles in place instead of proposing a
    create. Runs in an ephemeral OpenTofu container (no host shell needed)."""

    def __init__(self, host_name: str):
        super().__init__(f"Terraform Adopt: {host_name or 'unknown-host'}")
        self.host_name = str(host_name or "").strip()

    async def run(self, engine, context: dict) -> StageResult:
        if not self.host_name:
            return StageResult(False, "Missing host_name for adopt_host pipeline.")
        success, data = await engine.execute_terraform_provision(
            host_name=self.host_name,
            job_id=context.get("job_id", 0),
            mode="import",
            adopt_existing=True,
            dry_run=bool(context.get("dry_run")),
        )
        msg = (
            f"Adopted '{self.host_name}' into Terraform state (imported + planned)."
            if success else f"Adopt/import failed for '{self.host_name}'."
        )
        return StageResult(success, msg, data=data)


class TerraformStateCheckStage(BaseStage):
    """Read-only live check: run ``tofu state list`` for the host's environment and
    report whether its container resource is present in Terraform state. Never
    plans, imports or applies — safe to run at any time."""

    def __init__(self, host_name: str):
        super().__init__(f"Terraform State Check: {host_name or 'unknown-host'}")
        self.host_name = str(host_name or "").strip().lower()

    async def run(self, engine, context: dict) -> StageResult:
        if not self.host_name:
            return StageResult(False, "Missing host_name for state check.")
        try:
            ctx = await off_loop(engine._find_terraform_context_for_host, self.host_name)
        except Exception as exc:
            return StageResult(False, f"State check: {exc}")
        addr = (
            f'module.lxc_{ctx["node_name"]}.proxmox_virtual_environment_container'
            f'.ct["{self.host_name}"]'
        )
        success, data = await engine.execute_terraform_provision(
            host_name=self.host_name,
            job_id=context.get("job_id", 0),
            mode="state_list",
        )
        present = False
        try:
            log_text = await off_loop(
                Path(engine.config.get_log_path(context.get("job_id", 0))).read_text,
                encoding="utf-8", errors="replace")
            present = addr in log_text
        except Exception:
            pass
        verdict = "CREATED" if present else "NOT_CREATED"
        context["tf_state_status"] = verdict
        msg = f"Terraform state for '{self.host_name}': {verdict}."
        return StageResult(
            success, msg,
            data={"status": verdict, "addr": addr, **(data if isinstance(data, dict) else {})},
        )


class TerraformAdoptScopeStage(BaseStage):
    """Adopt every managed CT in a scope (a whole site, or 'all') into Terraform
    state by importing each one in turn — the bulk counterpart of the per-host
    Adopt. Imports are non-destructive; one host failing does not abort the rest."""

    def __init__(self, limit: str):
        self.limit = str(limit or "all").strip() or "all"
        super().__init__(f"Adopt Existing: {self.limit}")

    async def run(self, engine, context: dict) -> StageResult:
        inv_root = engine.base_git_dir / "inventory_state"
        hosts: list[str] = []
        for tfvars_path in inv_root.glob("*/*/terraform/terraform.tfvars.json"):
            try:
                site = tfvars_path.parents[2].name
            except IndexError:
                continue
            if self.limit != "all" and site != self.limit:
                continue
            try:
                with open(tfvars_path, "r", encoding="utf-8") as fh:
                    data = json.load(fh)
            except Exception:  # noqa: BLE001
                continue
            hosts.extend((data.get("containers") or {}).keys())
        hosts = sorted(set(h for h in hosts if h))
        if not hosts:
            return StageResult(True, f"Adopt scope '{self.limit}': no managed hosts to import.")
        log.info("Adopt scope '%s': importing %d managed host(s): %s", self.limit, len(hosts), ", ".join(hosts))
        ok, failed = 0, []
        for h in hosts:
            try:
                success, _ = await engine.execute_terraform_provision(
                    host_name=h, job_id=context.get("job_id", 0),
                    mode="import", adopt_existing=True,
                    dry_run=bool(context.get("dry_run")),
                )
            except Exception as exc:  # noqa: BLE001
                success = False
                log.error("Adopt: import failed for '%s': %s", h, exc)
            if success:
                ok += 1
            else:
                failed.append(h)
        msg = f"Adopt scope '{self.limit}': {ok}/{len(hosts)} imported"
        if failed:
            msg += f" (failed: {', '.join(failed)})"
        # Bulk import is best-effort: a single unreachable/absent CT shouldn't fail the job.
        return StageResult(True, msg)


class InfraPlanStage(BaseStage):
    """Whole-infrastructure read-only plan ("Check Env"): runs ``tofu plan``
    across every non-empty environment without applying anything."""

    def __init__(self):
        super().__init__("Infra Plan: all environments")

    async def run(self, engine, context: dict) -> StageResult:
        success, data = await engine.execute_terraform_infra(
            mode="plan",
            job_id=context.get("job_id", 0),
            force_apply=False,
            # What this plan was made from — an approval is bound to it (OS-12).
            controller_sha=await engine.pinned_controller_sha(context),
        )
        envs = data.get("environments", 0) if isinstance(data, dict) else 0
        pending = data.get("pending_envs", 0) if isinstance(data, dict) else 0
        if not success:
            msg = "Infrastructure plan failed."
        elif pending:
            msg = (
                f"Infrastructure plan completed across {envs} environment(s) — "
                f"{pending} environment(s) have pending changes awaiting approval."
            )
        else:
            msg = f"Infrastructure plan completed across {envs} environment(s) (no changes)."
        return StageResult(success, msg, data=data)


class InfraApplyStage(BaseStage):
    """Whole-infrastructure apply ("Deploy Infra"): runs ``tofu apply`` across
    every non-empty environment. Only reachable from explicit, operator-approved
    triggers (``approve`` payload flag) — never the automatic webhook path."""

    def __init__(self):
        super().__init__("Infra Deploy: all environments")

    async def run(self, engine, context: dict) -> StageResult:
        payload = context.get("payload") or {}
        force_apply = bool(payload.get("approve"))
        job_id = context.get("job_id", 0)
        head = await engine.pinned_controller_sha(context)
        reviewed = None
        if plan_binding.is_approval(payload):
            # The approval of a reviewed plan (audit OS-12): apply THAT plan or
            # nothing. An explicit "Deploy Infra" carries no plan and is not bound.
            expected, sha = payload.get("plan_expected"), str(payload.get("plan_controller_sha") or "")
            if not isinstance(expected, dict) or not expected or not sha:
                return StageResult(False, "This approval does not say which plan was reviewed (it was queued by an "
                                          "older plugin version or UI) — NOTHING was applied. Run Check Env and "
                                          "approve the new plan.")
            if not head or head.lower() != sha.lower():
                log.error(f"[TF] Approved plan was made at iac-controller@{sha[:12]}, the controller is at "
                          f"{(head or 'unknown')[:12]} now — nothing is applied; planning again for a new review.")
                await engine.execute_terraform_infra(mode="plan", job_id=job_id, force_apply=False,
                                                     controller_sha=head)
                return StageResult(False, f"The iac-controller moved from {sha[:12]} to {(head or 'unknown')[:12]} "
                                          "since the plan was reviewed — NOTHING was applied. A fresh plan was "
                                          f"created by this job (#{job_id}); review and approve it.")
            reviewed = {"controller_sha": sha, "expected": dict(expected)}
        success, data = await engine.execute_terraform_infra(
            mode="apply",
            job_id=job_id,
            force_apply=force_apply,
            reviewed=reviewed,
            controller_sha=head,
        )
        if isinstance(data, dict) and data.get("refused"):
            return StageResult(False, str(data["refused"]), data=data)
        # Hand the freshly created hosts to the follow-up bootstrap stage.
        if isinstance(data, dict):
            context["created_hosts"] = list(data.get("created_hosts") or [])
        envs = data.get("environments", 0) if isinstance(data, dict) else 0
        msg = (
            f"Infrastructure deploy completed across {envs} environment(s)."
            if success
            else "Infrastructure deploy failed."
        )
        return StageResult(success, msg, data=data)


class BootstrapNewHostsStage(BaseStage):
    """After a fleet-wide apply, automatically bootstrap every host whose LXC
    container was freshly (re)created — a brand-new CT has no ansible-agent yet
    and would otherwise sit unmanaged until an operator clicks Bootstrap by hand.
    Each bootstrapped host is then handed to the standard host rollout flow so
    its services get deployed too (same chain host_provision uses)."""

    def __init__(self):
        super().__init__("Bootstrap New Hosts")

    async def run(self, engine, context: dict) -> StageResult:
        hosts = [str(h).strip().lower() for h in (context.get("created_hosts") or []) if str(h).strip()]
        if not hosts:
            return StageResult(True, "No newly created hosts; nothing to bootstrap.")
        log.info("Auto-bootstrap: %d newly created host(s): %s", len(hosts), ", ".join(hosts))
        failures: list[str] = []
        for host in hosts:
            res = await ComplianceBootstrapStage(host_name=host).run(engine, context)
            if not res.success:
                failures.append(f"{host}: {res.message}")
                continue
            # Queue the standard host-scoped rollout so services follow automatically.
            await TriggerHostRolloutStage(host_name=host).run(engine, context)
        if failures:
            return StageResult(
                False,
                f"Auto-bootstrap failed for {len(failures)} of {len(hosts)} new host(s): "
                + "; ".join(failures),
            )
        return StageResult(True, f"Bootstrapped {len(hosts)} new host(s): {', '.join(hosts)}.")


class ComplianceBootstrapStage(BaseStage):
    """Runs the baseline compliance playbook against a single freshly-provisioned
    host, connecting as root with the Terraform-injected key (Vault:
    ``iac_tf_ssh_private_key``) before the ansible-agent account exists."""

    def __init__(self, host_name: str, wait_for_ssh: bool = True):
        super().__init__(f"Compliance Bootstrap: {host_name or 'unknown-host'}")
        self.host_name = str(host_name or "").strip().lower()
        self.wait_for_ssh = wait_for_ssh

    async def run(self, engine, context: dict) -> StageResult:
        if not self.host_name:
            return StageResult(False, "Missing host_name for compliance bootstrap.")
        if not await off_loop(engine.ctx.get_secret, "iac_tf_ssh_private_key"):
            return StageResult(
                False,
                "Missing root SSH private key. Set 'Root SSH Private Key' in the "
                "plugin Settings (Vault key iac_tf_ssh_private_key).",
            )
        if self.wait_for_ssh:
            await engine._await_host_ssh(self.host_name)
        inner = AnsiblePlaybookStage(
            name_override=self.name,
            playbook_path="playbooks/cd_playbooks/cd_compliance.yml",
            inventory_path="global/ansible/inventory.yml",
            limit=self.host_name,
            ssh_key_secret="iac_tf_ssh_private_key",
            remote_user="root",
        )
        return await inner.run(engine, context)

class InvalidateHostStateStage(BaseStage):
    """After a *complete reinstall* (Terraform actually re-created the LXC
    container), drop this host's entry from the persisted ``last_known_good``
    state. The subsequent host rollout's drift check then naturally sees the
    host's services as missing and redeploys exactly them on that host.

    No-op when Terraform made no changes, so ordinary idempotent re-runs keep
    the standard 'no drift -> deploy nothing' short-circuit untouched."""

    def __init__(self, host_name: str):
        super().__init__(f"Invalidate Host State: {host_name or 'unknown-host'}")
        self.host_name = str(host_name or "").strip().lower()

    async def run(self, engine, context: dict) -> StageResult:
        if not self.host_name:
            return StageResult(True, "No host_name; nothing to invalidate.")
        if not context.get("container_created"):
            return StageResult(True, "No fresh container created; preserving last_known_good.")

        record = await off_loop(engine.db.get_state, "last_known_good")
        state = (record.get("data") if record else {}) or {}
        removed = False
        for key in list(state.keys()):
            if str(key).strip().lower() == self.host_name:
                state.pop(key, None)
                removed = True
        if removed:
            await off_loop(engine.db.update_state, "last_known_good", state, "latest")
            return StageResult(
                True,
                f"Cleared '{self.host_name}' from last_known_good; host rollout will redeploy its services.",
            )
        return StageResult(True, f"Host '{self.host_name}' absent from last_known_good; nothing to clear.")

class TriggerHostRolloutStage(BaseStage):
    """Hands the freshly-provisioned + bootstrapped host off to the existing,
    already-coded host deployment path used by the Assignments tab 'Deploy Host'
    button: emit ``iac:webhook_verified`` with ``pipeline_type=rollout`` limited
    to this host. This runs as its own rollout job so the service deployment
    reuses the standard ansible-agent flow without duplicating any logic here."""

    def __init__(self, host_name: str):
        super().__init__(f"Trigger Host Rollout: {host_name or 'unknown-host'}")
        self.host_name = str(host_name or "").strip().lower()

    async def run(self, engine, context: dict) -> StageResult:
        if not self.host_name:
            return StageResult(False, "Missing host_name for host rollout hand-off.")
        # Emit exactly what the Assignments 'Deploy Host' button emits: a host-scoped
        # rollout that runs the per-host drift check and deploys only this host's
        # services on this host. Reuses the proven flow rather than duplicating it.
        payload = {
            "pipeline_type": "rollout",
            "limit": self.host_name,
            "manual": True,
            "source": "host_provision_chain",
            "trigger": "engine",
        }
        submit = getattr(engine, "submit_job_ex", None)
        if submit is None:
            # Engine used without the service (tests, legacy): the bus path — an
            # untrusted trigger there, which is fine for a plain host rollout.
            engine.ctx.emit("iac:webhook_verified", payload)
            return StageResult(True, f"Host rollout queued for '{self.host_name}' (existing Deploy Host flow).")
        try:
            res = await submit(payload, entitlements=("trigger",))
        except Exception as exc:
            return StageResult(False, f"Host rollout for '{self.host_name}' could not be queued: {exc}")
        # Report what really happened to the hand-off (audit OC-05): this stage
        # used to log "queued" also when the trigger had been dropped because a
        # rollout was queued or running — the new host then got no services.
        if not res.queued:
            blocker = f" (job #{res.duplicate_of})" if res.duplicate_of else ""
            log.warning(f"Host rollout for '{self.host_name}' NOT queued: {res.reason}{blocker}.")
            return StageResult(True, f"Host rollout for '{self.host_name}' NOT queued — {res.reason}{blocker}. "
                                     "Deploy the host's services once that job is done.")
        if res.outcome == "follow_up":
            return StageResult(True, f"Host rollout for '{self.host_name}' queued as job #{res.job_id}; it starts "
                                     f"when job #{res.waiting_for} (rollout in progress) is done.")
        if res.outcome == "coalesced":
            return StageResult(True, f"Host rollout for '{self.host_name}' is already queued as job #{res.job_id}.")
        return StageResult(True, f"Host rollout queued for '{self.host_name}' as job #{res.job_id}.")

class DetectDriftStage(BaseStage):
    def __init__(self):
        super().__init__("Detect State Drift")

    def _load_current_state_from_git(self, engine):
        """Parses all YAML files to build the current desired state, folding in
        profile-inherited services so each host's desired service set matches
        what the Assignments tab shows (direct + profile). This makes a complete
        reinstall redeploy the host's *full* service set, and lets profile-driven
        service changes register as drift."""
        assignments = {}
        base_dir = engine.config.git_repos_dir / "iac_controller" / "environments"
        sites_dir = base_dir / "sites"
        if not sites_dir.exists(): return {}

        # Load profiles once (name -> service list) for inheritance resolution.
        profiles = {}
        profiles_file = base_dir / "global" / "03_profiles.yml"
        if profiles_file.exists():
            try:
                with open(profiles_file, 'r') as f:
                    profiles = (yaml.safe_load(f) or {}).get("profiles") or {}
            except Exception:
                profiles = {}

        for yaml_file in sites_dir.rglob("*.yml"):
            try:
                with open(yaml_file, 'r') as f:
                    data = yaml.safe_load(f) or {}
                    # Just using hostnames as keys for this example
                    hosts = {**data.get("hosts", {}), **data.get("hardware_hosts", {})}
                    for host_name, host_data in hosts.items():
                        if not isinstance(host_data, dict): continue
                        if host_name not in assignments: assignments[host_name] = {}
                        assignments[host_name].update(host_data)
                        # Fold profile-inherited services into the host's service
                        # list so drift accounts for them (only profile-using hosts
                        # are affected; direct-only hosts keep their exact shape).
                        svcs = assignments[host_name].get("services")
                        if not isinstance(svcs, list): svcs = []
                        have = {s.get("name") for s in svcs if isinstance(s, dict) and s.get("name")}
                        for p in (host_data.get("profiles") or []):
                            for s in (profiles.get(p, {}).get("services") or []):
                                nm = s.get("name") if isinstance(s, dict) else (s if isinstance(s, str) else None)
                                if nm and nm not in have:
                                    svcs.append({"name": nm}); have.add(nm)
                        assignments[host_name]["services"] = svcs
            except Exception:
                continue
        return assignments

    def _get_host_services(self, state_dict: dict, host_name: str) -> set:
        """Helper to extract a simple set of service names for a given host."""
        svcs = set()
        # Guard every level: the state, the host entry, or its 'services' may be null
        # (a host with no services is stored as services: null) — `.get(k, default)`
        # returns the stored None over the default, so a plain default isn't enough.
        host_entry = (state_dict or {}).get(host_name) or {}
        for s in (host_entry.get("services") or []):
            if isinstance(s, dict) and s.get("name"): svcs.add(s["name"])
        return svcs

    async def run(self, engine, context: dict) -> StageResult:
        log.info("Comparing current desired state against last known good state...")
        
        # Every controller YAML is parsed here — off the loop, like the drift diff.
        current_desired_state = await off_loop(self._load_current_state_from_git, engine)
        if not current_desired_state:
            return StageResult(False, "Could not parse current desired state from Git.")

        # Save state to context so PersistStateStage can save it to the DB later
        context["current_desired_state"] = current_desired_state

        last_known_good_record = await off_loop(engine.db.get_state, "last_known_good")
        # `data` can be stored as null → coerce to {} so drift parsing never sees None.
        last_known_good_state = (last_known_good_record.get("data") if last_known_good_record else {}) or {}

        diff = await off_loop(DeepDiff, last_known_good_state, current_desired_state, ignore_order=True)

        if not diff:
            log.info("✅ No drift detected. Infrastructure is up to date.")
            context["stop_pipeline"] = True # Flag to stop the pipeline gracefully
            return StageResult(True, "No drift detected.")
        
        services_to_deploy = set()
        services_to_remove = set()

        # Intelligently parse the drift to find exactly WHICH services changed
        for change_type, changes in diff.items():
            paths = changes.keys() if isinstance(changes, dict) else changes
            for path in paths:
                m = re.match(r"root\['([^']+)'\](.*)", str(path))
                if not m: continue
                
                host_name, remainder = m.group(1), m.group(2)
                old_svcs = self._get_host_services(last_known_good_state, host_name)
                new_svcs = self._get_host_services(current_desired_state, host_name)

                if "['services']" in remainder:
                    # Only the services list changed on this host! 
                    # Find exactly which ones were added or removed
                    services_to_deploy.update(new_svcs - old_svcs)
                    services_to_remove.update(old_svcs - new_svcs)
                else:
                    # A core host property changed (like IP), we must redeploy all of its services
                    services_to_deploy.update(new_svcs)
        
        context["services_to_deploy"] = list(services_to_deploy)
        context["services_to_remove"] = list(services_to_remove)

        log.warning(f"DRIFT DETECTED: Deploying {len(services_to_deploy)} services, Cleaning up {len(services_to_remove)} services.")
        context["is_drift_run"] = True
        return StageResult(True, "Drift detected, proceeding with rollout.")

class CleanupOrphanedServicesStage(BaseStage):
    def __init__(self):
        super().__init__("Cleanup Orphaned Services")
        
    async def run(self, engine, context: dict) -> StageResult:
        to_remove = context.get("services_to_remove", [])
        if not to_remove:
            return StageResult(True, "No services require cleanup.")
            
        # TODO(agent): orphan teardown is NOT implemented — this stage only logs.
        # It is wired into the live rollout pipeline, so the flow implies a
        # capability that does not run. Either implement the cleanup playbook call
        # below or remove the stage from RolloutStrategy.build_stages (audit -018).
        log.warning(
            "Orphan cleanup is a no-op (not implemented): %d service(s) would be "
            "removed: %s", len(to_remove), ", ".join(to_remove),
        )
        # FUTURE: await engine.execute_ansible_docker(playbook_subpath="playbooks/cleanup.yml", extra_vars={"services_to_kill": ",".join(to_remove)}, ...)
        return StageResult(True, "Orphan cleanup skipped (not implemented).")

class PersistStateStage(BaseStage):
    def __init__(self):
        super().__init__("Persist State to DB")
    async def run(self, engine, context: dict) -> StageResult:
        if context.get("dry_run"):
            # A --check rollout deployed nothing; recording the desired state as
            # last_known_good would hide the drift from the next real rollout.
            log.info("DRY-RUN: not persisting 'last_known_good' (nothing was deployed).")
            return StageResult(True, "Dry-run: state not persisted.")
        log.info("Persisting new 'last_known_good' state to database...")
        new_state = context.get("current_desired_state")
        if new_state:
            # Use a placeholder 'latest' for commit hash for now
            await off_loop(engine.db.update_state, "last_known_good", new_state, "latest")
        return StageResult(True, "State persisted.")

# ============================================================================
# PIPELINE STRATEGIES (factory + polymorphism)
# ----------------------------------------------------------------------------
# Each pipeline type is a polymorphic strategy that knows how to derive its DB
# tag and assemble its type-specific stage list. Strategies are resolved through
# ``get_pipeline_strategy`` (a registry/factory), replacing the two long
# ``if/elif pipeline_type == ...`` ladders that used to live in
# ``run_pipeline``. The shared envelope — repo sync, generation, optional state
# commit, execution, notifications and the concurrency guards — stays in
# ``DeploymentEngine.run_pipeline``.
#
# TODO(agent): once the in-file stage classes move into the stages/ package
# (audit finding -016), these strategies can move into their own module too.
# ============================================================================


class PipelineStrategy:
    """Base strategy for a single pipeline type.

    Subclasses set the class attributes below (shared-prefix toggles) and
    implement :meth:`build_stages`. The default :meth:`db_tag` returns the bare
    pipeline type.
    """

    #: also sync the infra_engine repo before generation
    sync_infra_engine: bool = False
    #: commit/push the generated inventory_state after generation. True for every
    #: pipeline that runs DynamicRuleExecutionStage: the rule engine diffs exactly
    #: the commit made here. Pipelines WITHOUT the rule engine (single_service,
    #: state_check, adopt_host) must stay False — committing there would consume an
    #: iac-controller change silently, and the next infra_plan/rollout would see
    #: "no_changes" and skip the rules (terraform plan, baseline roles) for it.
    commit_state: bool = True
    #: execute via the named-task organizer (host_provision tracking) rather than
    #: the flat stage loop
    organizes_tasks: bool = False

    def db_tag(self, payload: dict) -> str:
        """DB ``pipeline_type`` tag for this run (defaults to the bare type)."""
        return str(payload.get("pipeline_type") or "")

    def build_stages(self, engine: "DeploymentEngine", payload: dict, context: dict) -> list:
        """Type-specific stages appended after the shared sync/generate prefix."""
        raise NotImplementedError


class SingleServiceStrategy(PipelineStrategy):
    commit_state = False

    def db_tag(self, payload):
        return f"single_service:{payload.get('service_name')}"

    @staticmethod
    def target_hosts_of(payload: dict) -> list[str]:
        """Normalised ``target_hosts`` of a job payload (service_reconcile, 1.8): the deploy
        is limited to these hosts. Empty → the whole service/stage group as before."""
        seen: list[str] = []
        for h in (payload or {}).get("target_hosts") or []:
            name = str(h or "").strip().lower()
            if name and name not in seen:
                seen.append(name)
        return sorted(seen)

    def build_stages(self, engine, payload, context):
        svc_name = payload.get("service_name")
        svc_branch = payload.get("service_branch", "main")
        service_group = f"service_{str(svc_name).replace('-', '_')}"
        target_group = (
            "stage_dev" if svc_branch == "dev" or str(svc_branch).endswith("-dev")
            else ("stage_test" if svc_branch == "test" else service_group)
        )
        target_hosts = self.target_hosts_of(payload)
        if target_hosts:
            # Host limit: only the hosts whose rendered entry changed, intersected with the
            # service group (`h1:h2:&service_x`) — the playbooks use target_group as `hosts:`.
            target_group = ":".join(target_hosts) + f":&{service_group}"
            log.info("ENGINE: single_service %s limited to %d host(s): %s", svc_name, len(target_hosts), ", ".join(target_hosts))
        # Route the execution playbook by the service's deploy_type: 'ansible'
        # → native execution chain (plus its build roles dir appended to
        # ANSIBLE_ROLES_PATH), anything else → docker_compose chain. Same
        # "service" category / trigger endpoints either way.
        playbook_path, extra_roles = service_rollout_selector(engine, svc_name)
        return [
            BranchPolicyStage(payload),
            CloneServiceRepoStage(svc_name, svc_branch, payload),
            # Maintenance windows (1.6): decide on the fresh service.yml whether to
            # run now, park until the window, or run with a warning; marks the override.
            MaintenancePolicyStage(svc_name, svc_branch, payload),
            AnsiblePlaybookStage(
                name_override=f"Single Service: {svc_name} ({svc_branch})",
                playbook_path=playbook_path,
                inventory_path="global/ansible/inventory.yml",
                limit=target_group,
                extra_vars={
                    "SERVICE_BRANCH": svc_branch,
                    "target_service": svc_name,
                    "target_group": target_group,
                    "LOCAL_SERVICES_DIR": str(engine.config.services_dir),
                },
                extra_roles_paths=extra_roles,
            ),
        ]


class HostProvisionStrategy(PipelineStrategy):
    sync_infra_engine = True
    organizes_tasks = True

    def db_tag(self, payload):
        return f"host_provision:{payload.get('host_name')}"

    def build_stages(self, engine, payload, context):
        host_name = payload.get("host_name")
        context["host_name"] = host_name  # for task tracking
        stages = [TerraformProvisionStage(host_name=host_name)]
        # Ansible init: first compliance/baseline run as root (creates ansible-agent).
        if not payload.get("skip_bootstrap"):
            stages.append(ComplianceBootstrapStage(host_name=host_name))
        # Service deployment stage for the host_provision pipeline.
        if not payload.get("skip_service_deploy"):
            stages.append(ServiceDeployStage(host_name=host_name))
        # Hand off to the existing host deployment (rollout limit=host).
        if not payload.get("skip_rollout"):
            # On a complete reinstall, clear stale per-host state so the rollout's
            # drift check redeploys this host's services.
            stages.append(InvalidateHostStateStage(host_name=host_name))
            stages.append(TriggerHostRolloutStage(host_name=host_name))
        stages.append(DynamicRuleExecutionStage("host_provision"))
        return stages


class InitHostStrategy(PipelineStrategy):
    sync_infra_engine = True

    def db_tag(self, payload):
        return f"init_host:{payload.get('host_name')}"

    def build_stages(self, engine, payload, context):
        # Terraform-only: bring the bare container into existence. No Ansible
        # bootstrap/compliance/service deploy — just provision the host.
        host_name = payload.get("host_name")
        context["host_name"] = host_name
        return [
            TerraformProvisionStage(host_name=host_name),
            DynamicRuleExecutionStage("init_host"),
        ]


class StateCheckStrategy(PipelineStrategy):
    sync_infra_engine = True
    commit_state = False

    def db_tag(self, payload):
        return f"state_check:{payload.get('host_name')}"

    def build_stages(self, engine, payload, context):
        # Read-only: `tofu state list` for the host; reports CREATED/NOT_CREATED.
        host_name = payload.get("host_name")
        context["host_name"] = host_name
        return [TerraformStateCheckStage(host_name=host_name)]


class AdoptHostStrategy(PipelineStrategy):
    sync_infra_engine = True
    commit_state = False

    def db_tag(self, payload):
        # Host-scoped adopt is tagged adopt_host:<host> so History/feeds show the
        # target; a scope/'all' adopt stays bare "adopt_host".
        host = str(payload.get("host_name") or "").strip()
        return f"adopt_host:{host}" if host else "adopt_host"

    def build_stages(self, engine, payload, context):
        # Import existing CT(s) into Terraform state (then plan to verify) so
        # manually-created containers come under management without recreation.
        host_name = str(payload.get("host_name") or "").strip()
        if host_name.lower() == "all":
            # A row queued before the scope fix: "all" was never a host.
            return [TerraformAdoptScopeStage(limit="all")]
        if host_name and not engine.is_known_host(host_name) and engine.is_known_site(host_name):
            # A caller handed the SITE as host_name ("Adopt Host onprem" failed with
            # "No terraform.tfvars.json contains host 'onprem'"): adopt the scope.
            log.info("Adopt: '%s' is a site, not a host — adopting the whole site.", host_name)
            return [TerraformAdoptScopeStage(limit=host_name)]
        if host_name:
            context["host_name"] = host_name
            return [TerraformAdoptStage(host_name=host_name)]
        return [TerraformAdoptScopeStage(limit=payload.get("limit") or "all")]


class BootstrapComplianceStrategy(PipelineStrategy):
    def db_tag(self, payload):
        return f"bootstrap_compliance:{payload.get('host_name')}"

    def build_stages(self, engine, payload, context):
        # `host_name` bootstraps one host (waits for SSH first); `limit` ('all' or
        # a site) runs the compliance playbook across that group in one pass.
        host_name = payload.get("host_name")
        if host_name:
            bootstrap_stage = ComplianceBootstrapStage(host_name=host_name)
        else:
            _limit = payload.get("limit") or "all"
            bootstrap_stage = AnsiblePlaybookStage(
                name_override=f"Compliance Bootstrap: {_limit}",
                playbook_path="playbooks/cd_playbooks/cd_compliance.yml",
                inventory_path="global/ansible/inventory.yml",
                limit=_limit,
                ssh_key_secret="iac_tf_ssh_private_key",
                remote_user="root",
            )
        return [bootstrap_stage, DynamicRuleExecutionStage("bootstrap_compliance")]


class ComplianceStrategy(PipelineStrategy):
    def db_tag(self, payload):
        return f"compliance:{payload.get('host_name')}"

    def build_stages(self, engine, payload, context):
        # Baseline compliance playbook run as the svc account (ansible-agent) over
        # the standard inventory — no root, no service deployment. `host_name`
        # targets one host; `limit` ('all' or a site) runs it across that group.
        host_name = payload.get("host_name")
        _limit = host_name or payload.get("limit") or "all"
        return [
            AnsiblePlaybookStage(
                name_override=f"Compliance: {_limit}",
                playbook_path="playbooks/cd_playbooks/cd_compliance.yml",
                inventory_path="global/ansible/inventory.yml",
                limit=_limit,
                # Defaults: remote_user="ansible-agent", ssh_key_secret="ansible_ssh_key".
            ),
            DynamicRuleExecutionStage("compliance"),
        ]


class InfraPlanStrategy(PipelineStrategy):
    # infra_plan is what an iac-controller push on main triggers (controller CI job
    # trigger-orchestrator-infra-plan). It publishes the generated state like
    # rollout/infra_apply: before 1.5.3 it did not, so the remote went stale and
    # its rule engine kept diffing the last commit that some other pipeline made.
    sync_infra_engine = True

    def build_stages(self, engine, payload, context):
        return [InfraPlanStage(), DynamicRuleExecutionStage("infra_plan")]


class InfraApplyStrategy(PipelineStrategy):
    sync_infra_engine = True

    def build_stages(self, engine, payload, context):
        # BootstrapNewHostsStage picks up context["created_hosts"] set by the
        # apply stage, so freshly created CTs get their compliance bootstrap and
        # host rollout automatically instead of requiring a manual Bootstrap click.
        return [InfraApplyStage(), BootstrapNewHostsStage(), DynamicRuleExecutionStage("infra_apply")]


class RolloutStrategy(PipelineStrategy):
    def db_tag(self, payload):
        # Host-scoped rollouts are tagged rollout:<host> so the job list reads
        # like the provision job that spawned them.
        _limit = str(payload.get("limit") or "").strip().lower()
        return f"rollout:{_limit}" if (_limit and _limit != "all") else "rollout"

    def build_stages(self, engine, payload, context):
        target_services = payload.get("target_services")
        if target_services is not None:
            log.info(
                "ENGINE: rollout constrained to %s services on limit '%s'.",
                len(target_services),
                payload.get("limit", "all"),
            )
        return [
            DetectDriftStage(),
            SyncAllServicesStage(),
            AsyncBulkRolloutStage(
                inventory_path="global/ansible/inventory.yml",
                limit=payload.get("limit", "all"),
                target_services=target_services,
            ),
            CleanupOrphanedServicesStage(),
            DynamicRuleExecutionStage("rollout"),
            PersistStateStage(),
        ]


class DefaultPipelineStrategy(PipelineStrategy):
    """Fallback for types without a dedicated strategy (e.g. connectivity)."""

    def build_stages(self, engine, payload, context):
        return [DynamicRuleExecutionStage(str(payload.get("pipeline_type") or ""))]


# Registry: pipeline_type -> singleton strategy instance.
PIPELINE_STRATEGIES: dict[str, PipelineStrategy] = {
    "single_service":       SingleServiceStrategy(),
    "host_provision":       HostProvisionStrategy(),
    "init_host":            InitHostStrategy(),
    "state_check":          StateCheckStrategy(),
    "adopt_host":           AdoptHostStrategy(),
    "bootstrap_compliance": BootstrapComplianceStrategy(),
    "compliance":           ComplianceStrategy(),
    "infra_plan":           InfraPlanStrategy(),
    "infra_apply":          InfraApplyStrategy(),
    "rollout":              RolloutStrategy(),
}
_DEFAULT_PIPELINE_STRATEGY = DefaultPipelineStrategy()


def get_pipeline_strategy(pipeline_type: str) -> PipelineStrategy:
    """Factory: resolve the strategy for ``pipeline_type`` (default fallback)."""
    return PIPELINE_STRATEGIES.get(pipeline_type, _DEFAULT_PIPELINE_STRATEGY)


# The dispatch-key owner of the pipeline executing in this context: set by
# DeploymentEngine.run_pipeline around _execute_dispatched, which releases the
# keys itself once the job's row is final (see _release_dispatch_keys).
_dispatch_owner_ctxvar: contextvars.ContextVar = contextvars.ContextVar("iac_dispatch_owner", default=None)

# --- THE ENGINE ---

class DeploymentEngine:
    def __init__(self, ctx, state, db, config, socket_client=None):
        self.ctx = ctx
        self.state = state
        self.db = db
        self.config = config
        self.socket_client = socket_client
        self.base_git_dir = self.config.git_repos_dir
        self.pending_syncs = {}
        self._pipeline_dispatch_lock = asyncio.Lock()
        self._active_single_service_keys: set[str] = set()
        self._active_terraform_host_keys: set[str] = set()
        # In-flight rollout keys ('rollout:<host>' or 'rollout:all'). Mirrors the
        # single_service/terraform guards above to close the TOCTOU window between
        # the concurrency check and create_job() marking the job RUNNING in the DB.
        self._active_rollout_keys: set[str] = set()
        # Only one OpenTofu container may run at a time.  Concurrent runs race
        # on provider downloads, share the S3 state backend lock, and can
        # confuse resource-targeting.  A second host_provision queued while one
        # is running will wait here rather than fail with a network timeout.
        self._terraform_run_semaphore = asyncio.Semaphore(1)
        # Serializes the shared-inventory mutation phase: concurrent pipelines used to
        # regenerate /data/storage/git_repos/inventory_state in place while another was
        # mid-deploy reading it, leaking CHANGE_ME/example.com placeholder defaults.
        # Held only around generation; deploys then read an immutable per-job snapshot.
        self._shared_state_lock = asyncio.Lock()
        # Single writer for the whole sync → generate → commit/push sequence of
        # inventory_state (outer lock; _shared_state_lock stays the inner one). Without
        # it, pipeline B's "Sync Repo: inventory_state" (reset --hard origin) wiped
        # pipeline A's freshly generated files before A committed them, and the
        # iac-controller SHA recorded in the commit could belong to another sync.
        self._state_publish_lock = asyncio.Lock()
        ctx.subscribe("git:status_update")(self._on_git_status)
        # Cluster control plane (plugin ≥ 1.4): the shared JobQueue (set by the
        # service) receives log lines and runner snapshots so every instance can
        # show them; per-job log writers and the last runner push per job.
        self.queue = None
        self._log_writers: dict[int, "JobLogWriter"] = {}
        self._runners_last_push: dict[int, float] = {}
        # Service reconcile (1.8): the service installs its ``enqueue_pipeline`` here so the
        # rule engine can queue jobs and SEE a DuplicateJob (the bus path swallows it); the
        # store keeps pending/deferred detections in the shared DB (every instance).
        self.enqueue_pipeline = None
        try:
            from core.api import db_instance as _db_instance
            _lock = getattr(_db_instance, "advisory_lock", None)
        except Exception:  # pragma: no cover - core without db_instance
            _lock = None
        self.reconcile_store = ReconcileStore(db, lock_factory=_lock if callable(_lock) else None)
        # Entity-Registry CI ids of the last publish: ("host", name) and
        # ("service", host, service) → UUID. Feeds the monitoring sync, the
        # maintenance publisher and the policy stage (runner instances only).
        self._ci_map: dict[tuple, str] = {}
        # job id -> dry-run flag of the persisted payload (see _job_is_dry_run).
        self._job_modes: dict[int, bool] = {}
        # Jobs an operator asked to abort. ONLY these become ABORTED when their
        # task is cancelled; any other cancellation (plugin reload, draining
        # instance, fenced job) detaches the job without a terminal status.
        self._abort_requested: set[int] = set()
        # job id -> (stage index, stage count, stage name) of the running stage.
        self._job_stage: dict[int, tuple] = {}
        # Why the runner is stopping (set by IaCService.shutdown) — for the log.
        self.detaching: str | None = None
        # job id -> redactor holding the secret values that job was given.
        self._redactors: dict[int, SecretRedactor] = {}

    def _runner_image(self, kind: str) -> str:
        """Runner image for ``kind`` (ansible|terraform), verified against the
        allowlist right before use — raises instead of starting a container from
        an image somebody pointed elsewhere (audit OS-02)."""
        checked = getattr(self.config, "checked_runner_image", None)
        if callable(checked):
            return checked(kind)
        return self.config.ansible_docker_image if kind == "ansible" else self.config.terraform_docker_image

    # -- writes that never run on the event loop (review C3 / audit OC-08) ------------
    @staticmethod
    def _merge_progress(waiting: dict, new: dict) -> dict:
        """Two progress updates in a row, as one: the newer value of each field
        wins, a field the newer update leaves out keeps the older value."""
        merged = dict(waiting)
        merged.update({k: v for k, v in new.items() if v is not None and v != ""})
        return merged

    def _write_progress(self, job_id, values: dict):
        extra = {"exec_state": values["exec_state"]} if values.get("exec_state") is not None else {}
        return self.db.update_progress(job_id, values.get("progress"), values.get("current_step"), **extra)

    @property
    def _progress(self) -> CoalescedWriter:
        """Progress/step writer of the running jobs: off the loop, one write in
        flight per job, newest wins (see offloop.CoalescedWriter)."""
        writer = self.__dict__.get("_progress_writer")
        if writer is None:
            writer = self.__dict__["_progress_writer"] = CoalescedWriter(
                self._write_progress, merge=self._merge_progress, name="progress")
        return writer

    @property
    def _runner_snapshots(self) -> CoalescedWriter:
        """Runner snapshot writer (``JobQueue.set_runners``), same rules."""
        writer = self.__dict__.get("_runner_snapshot_writer")
        if writer is None:
            writer = self.__dict__["_runner_snapshot_writer"] = CoalescedWriter(
                lambda job_id, snapshot: self.queue.set_runners(job_id, snapshot), name="runners")
        return writer

    def push_progress(self, job_id, progress=None, current_step=None, *, exec_state=None) -> None:
        """Record progress / the current step of a running job. Never blocks:
        the database write happens in the plugin's thread pool, and while one is
        in flight later calls are folded into a single waiting write. A step per
        Ansible TASK line used to be a synchronous UPDATE on the event loop —
        with a dead connection each one froze the instance until the socket
        timeout (prod 2026-11-11)."""
        if job_id in (None, -1):
            return
        self._progress.push(job_id, {"progress": progress, "current_step": current_step, "exec_state": exec_state})

    async def flush_progress(self, job_id, timeout: float | None = 5.0) -> bool:
        """Wait (bounded) until the progress of ``job_id`` is in the database."""
        return await self._progress.flush(job_id, timeout)

    def write_progress_now(self, job_id, progress=None, current_step=None, **kwargs) -> bool:
        """Synchronous (call through ``off_loop``): write this step after the
        write in flight; whatever was still waiting is superseded by it."""
        writer = self._progress
        with writer.exclusive(job_id):
            writer.discard(job_id)
            return bool(self.db.update_progress(job_id, progress, current_step, **kwargs))

    def close_job_row(self, job_id, status: str, *, step: str | None = None, progress=None,
                      end_override: bool = True) -> bool:
        """Synchronous (call through ``off_loop``): the terminal write of a job
        this process executes — last progress first, then the status, as ONE
        ordered unit. It holds the job's progress lock, so it runs after the
        progress write in flight and no later one can follow: a terminal write
        is never overtaken by a late progress write. Returns ``update_job``'s
        result (False: closed/taken over elsewhere, or the database is away —
        see ``JobDatabase.unwritten_terminal``).

        This is also where the bounded retry of the terminal write sleeps
        (review C5, up to 7.5 s): in a pool thread, never on the event loop.
        """
        writer = self._progress
        with writer.exclusive(job_id):
            values = self._merge_progress(writer.take(job_id) or {}, {"progress": progress, "current_step": step})
            if any(v is not None for v in values.values()):
                self._write_progress(job_id, values)
            done = bool(self.db.update_job(job_id=job_id, status=status))
            writer.seal(job_id)
        if end_override:
            self.end_override_for(job_id)
        return done

    def get_default_ansible_stages(self, pipeline_type: str = "connectivity"):
        if pipeline_type == "rollout":
            return [AsyncBulkRolloutStage(inventory_path="global/ansible/inventory.yml", limit="all")]
        return [
            AnsiblePlaybookStage(
                name_override="CONNECTIVITY TEST", 
                playbook_path="playbooks/cd_playbooks/cd_test_inventory.yml", 
                inventory_path="global/ansible/inventory.yml", 
                limit="docker-hydra"
            )
        ]

    def _load_generated_inventory(self) -> dict:
        inventory_path = self.base_git_dir / "inventory_state" / "global" / "ansible" / "inventory.yml"
        if not inventory_path.exists():
            return {}
        with open(inventory_path, "r", encoding="utf-8") as handle:
            return yaml.safe_load(handle) or {}

    def _load_service_docker_names(self) -> dict:
        """Build a slug→docker_name mapping by reading service.yml files in services_dir."""
        mapping: dict[str, str] = {}

        def _normalize_slug(raw: str) -> str:
            return "".join(ch for ch in str(raw or "").lower() if ch.isalnum())

        def _slug_aliases(raw: str) -> set[str]:
            # Accept common slug variants (hyphen/underscore/case) from generated inventory.
            base = str(raw or "").strip()
            if not base:
                return set()
            aliases = {
                base,
                base.lower(),
                base.replace("-", "_"),
                base.replace("_", "-"),
                base.lower().replace("-", "_"),
                base.lower().replace("_", "-"),
            }
            return {a for a in aliases if a}

        candidate_dirs: list[Path] = []
        for path_candidate in [
            self.config.services_dir,
            Path(getattr(self.config, "host_services_dir", "")),
            Path("/app/.dev/storage/services"),
            Path("/workspace/.dev/storage/services"),
            Path.cwd() / ".dev" / "storage" / "services",
        ]:
            if path_candidate and path_candidate.exists() and path_candidate.is_dir():
                candidate_dirs.append(path_candidate)

        # Deduplicate while preserving order so the configured path wins.
        seen_dirs: set[str] = set()
        unique_dirs: list[Path] = []
        for d in candidate_dirs:
            key = str(d.resolve())
            if key in seen_dirs:
                continue
            seen_dirs.add(key)
            unique_dirs.append(d)

        for services_dir in unique_dirs:
            for svc_yml in services_dir.rglob("service.yml"):
                try:
                    with open(svc_yml, "r", encoding="utf-8") as fh:
                        data = yaml.safe_load(fh) or {}
                    docker_name = (data.get("service") or {}).get("name")
                    slug = svc_yml.parent.name
                    if docker_name and slug:
                        for alias in _slug_aliases(slug):
                            mapping[alias] = docker_name
                        mapping[_normalize_slug(slug)] = docker_name
                except Exception:
                    continue

        if mapping:
            log.info(f"MONITORING: loaded {len(mapping)} service slug aliases for container-name mapping")
        return mapping

    @staticmethod
    def _coerce_monitoring_flag(value):
        """``monitoring: false`` / ``monitoring: {enabled: false}`` -> False/True, anything else None."""
        if isinstance(value, dict):
            value = value.get("enabled")
        return value if isinstance(value, bool) else None

    def _load_service_monitoring_defaults(self) -> dict:
        """slug -> False for every service.yml that opts out via ``monitoring.enabled: false``.

        Same lookup as ``_load_service_docker_names``; only an explicit opt-out is returned."""
        defaults: dict[str, bool] = {}
        cfg = getattr(self, "config", None)
        dirs = [
            getattr(cfg, "services_dir", None),
            getattr(cfg, "host_services_dir", None) or None,  # "" must not become Path("") == cwd
            Path("/app/.dev/storage/services"),
            Path("/workspace/.dev/storage/services"),
            Path.cwd() / ".dev" / "storage" / "services",
        ]
        dirs = [Path(d) for d in dirs if d]
        for services_dir in dirs:
            if not (services_dir and services_dir.exists() and services_dir.is_dir()):
                continue
            for svc_yml in services_dir.rglob("service.yml"):
                try:
                    with open(svc_yml, "r", encoding="utf-8") as fh:
                        data = yaml.safe_load(fh) or {}
                except Exception:
                    continue
                if self._coerce_monitoring_flag(data.get("monitoring")) is False:
                    slug = svc_yml.parent.name
                    for key in {slug, slug.lower(), slug.replace("-", "_"), slug.replace("_", "-")}:
                        defaults.setdefault(key, False)
                    defaults.setdefault("".join(ch for ch in slug.lower() if ch.isalnum()), False)
        return defaults

    def _build_monitoring_inventory_payload(self, inventory: dict) -> dict:
        all_hosts = (inventory.get("all") or {}).get("hosts") or {}
        children = (inventory.get("all") or {}).get("children") or {}
        host_groups: dict[str, list[str]] = {}
        for group_name, group_data in children.items():
            for host_name in (group_data.get("hosts") or {}).keys():
                host_groups.setdefault(host_name, []).append(group_name)

        docker_name_map = self._load_service_docker_names()
        monitoring_defaults = self._load_service_monitoring_defaults()

        def _resolve_docker_name(slug: str) -> str:
            direct = docker_name_map.get(slug)
            if direct:
                return direct
            normalized = "".join(ch for ch in str(slug or "").lower() if ch.isalnum())
            return docker_name_map.get(normalized) or slug

        # Entity-Registry ids from the last identify (maintenance windows, 1.6): the
        # monitoring stores ci_id per monitor so windows/overrides can be matched.
        ci_map = getattr(self, "_ci_map", None) or {}

        hosts = []
        services = []
        for host_name, host_data in all_hosts.items():
            groups = sorted(host_groups.get(host_name, []))
            stage = next((group[len("stage_"):] for group in groups if group.startswith("stage_")), None)
            site = next((group[len("site_"):] for group in groups if group.startswith("site_")), None)
            host_ci = ci_map.get(("host", host_name))
            hosts.append(
                {
                    "host_name": host_name,
                    "hostname": host_data.get("hostname") or host_name,
                    "address": host_data.get("ansible_host"),
                    "ansible_host": host_data.get("ansible_host"),
                    "groups": groups,
                    "ansible_groups": groups,
                    "baseline_roles": public_names(host_data.get("baseline_roles")),
                    "profiles": public_names(host_data.get("profiles")),
                    # Allowlisted placement facts only: the merged block of a
                    # hypervisor carries its Proxmox password, API token and SSH
                    # key, and the monitoring serves its metadata to every viewer.
                    "terraform": public_terraform(host_data.get("terraform")),
                    "site": site,
                    "stage": stage,
                    "ci_id": host_ci,
                }
            )

            for service in host_data.get("services") or []:
                if not isinstance(service, dict) or not service.get("name"):
                    continue
                slug = str(service.get("name"))
                docker_name = _resolve_docker_name(slug)
                # Precedence: controller services[].config.monitoring > service.yml
                # monitoring.enabled > on. Only the resolved boolean goes out.
                cfg = service.get("config") if isinstance(service.get("config"), dict) else {}
                monitoring_enabled = self._coerce_monitoring_flag(cfg.get("monitoring"))
                if monitoring_enabled is None:
                    normalized = "".join(ch for ch in slug.lower() if ch.isalnum())
                    monitoring_enabled = monitoring_defaults.get(slug, monitoring_defaults.get(normalized, True))
                services.append(
                    {
                        "host_name": host_name,
                        "hostname": host_data.get("hostname") or host_name,
                        "address": host_data.get("ansible_host"),
                        "service_name": docker_name,
                        "service_slug": slug,
                        "name": docker_name,
                        "state": public_scalar(service.get("state")),
                        "desired_state": public_scalar(service.get("state")),
                        "deploy_type": public_scalar(service.get("deploy_type")),
                        "git_repo": public_url(service.get("git_repo")),
                        "git_version": public_scalar(service.get("git_version")),
                        # Never the service's config block (vars + secrets of the
                        # SSoT). The key stays, empty, so the consumer overwrites
                        # what plugin versions <= 1.6.1 stored there.
                        "config": {},
                        # Resolved opt-out boolean only (never the config block itself).
                        "monitoring_enabled": monitoring_enabled,
                        "groups": groups,
                        "ansible_groups": groups,
                        "site": site,
                        "stage": stage,
                        "ci_id": ci_map.get(("service", host_name, slug)),
                        "host_ci_id": host_ci,
                    }
                )

        source_revision = sha256(
            json.dumps({"hosts": hosts, "services": services}, sort_keys=True, default=str).encode("utf-8")
        ).hexdigest()
        return {
            "owner_source": "orchestrator_service",
            "source_revision": source_revision,
            "hosts": hosts,
            "services": services,
        }

    async def emit_monitoring_inventory_sync(self):
        try:
            # Parsing the generated inventory takes about a second (635 KB of
            # YAML), building the payload reads every service.yml: off the loop.
            inventory = await off_loop(self._load_generated_inventory)
            if not inventory:
                return
            payload = await off_loop(self._build_monitoring_inventory_payload, inventory)
            await self._post_monitoring_inventory(payload)
        except Exception as exc:
            log.error(f"MONITORING: Failed to post inventory sync: {exc}")

    async def _post_monitoring_inventory(self, payload: dict) -> None:
        from config import settings
        import httpx

        api_key = settings.LYNDRIX_SYSTEM_API_KEY
        if not api_key:
            log.warning(
                "MONITORING: LYNDRIX_SYSTEM_API_KEY not set — inventory sync skipped. "
                "Set a system API key to enable automatic monitoring population."
            )
            return

        url = (
            f"http://127.0.0.1:{settings.PORT}"
            "/api/plugins/lyndrix.plugin.state_monitoring/inventory-sync"
        )
        async with httpx.AsyncClient(timeout=15.0) as client:
            resp = await client.post(
                url,
                json=payload,
                headers={"Authorization": f"Bearer {api_key}"},
            )

        if resp.status_code == 404:
            log.debug("MONITORING: State Monitoring plugin not installed — skipping inventory sync.")
        elif resp.status_code == 403:
            log.warning("MONITORING: State Monitoring plugin not enabled or API key lacks api:write — skipping.")
        elif not resp.is_success:
            log.error(f"MONITORING: Inventory sync API returned {resp.status_code}: {resp.text[:200]}")
        else:
            log.info(
                f"MONITORING: Posted inventory sync — "
                f"{len(payload['hosts'])} hosts, {len(payload['services'])} services."
            )

    # ------------------------------------------------------------------
    # Generic inventory event — consumed by any interested plugin
    # ------------------------------------------------------------------

    # Credentials never leave the plugin: the merged terraform block can carry
    # the Proxmox password/token and the SSH key. Every outbound payload (bus,
    # monitoring sync, snapshots) uses the allowlist in public_projection.
    @classmethod
    def _public_terraform(cls, block: dict | None) -> dict:
        """Allowlisted, credential-free view of a host's terraform block."""
        return public_terraform(block)

    def _build_inventory_hosts(self, inventory: dict | None = None) -> list[dict]:
        """Generic host list from the generated inventory (sync — YAML read)."""
        inventory = inventory if inventory is not None else self._load_generated_inventory()
        if not inventory:
            return []
        all_hosts = (inventory.get("all") or {}).get("hosts") or {}
        children = (inventory.get("all") or {}).get("children") or {}

        host_groups: dict[str, list[str]] = {}
        for group_name, group_data in children.items():
            for host_name in (group_data.get("hosts") or {}).keys():
                host_groups.setdefault(host_name, []).append(group_name)

        hosts: list[dict] = []
        for host_name, host_data in all_hosts.items():
            groups = sorted(
                set(host_groups.get(host_name, [])) | set(host_data.get("ansible_groups") or [])
            )
            is_hypervisor = (
                "physical_infrastructure" in groups or host_data.get("type") == "hypervisor"
            )
            hosts.append({
                "name": host_name,
                "hostname": host_data.get("hostname") or host_name,
                "ip": host_data.get("ansible_host"),
                "groups": groups,
                "baseline_roles": public_names(host_data.get("baseline_roles")),
                "terraform": self._public_terraform(host_data.get("terraform")),
                "entity_type": "hypervisor" if is_hypervisor else "host",
                "site": next((g[len("site_"):] for g in groups if g.startswith("site_")), None),
                "stage": next((g[len("stage_"):] for g in groups if g.startswith("stage_")), None),
                # Maintenance windows (1.6): the host's own blocks travel with the event
                # (consumers evaluate them with core.api.maintenance).
                "maintenance": scrub(host_data.get("maintenance")) if isinstance(host_data.get("maintenance"), dict) else None,
                "incidents": scrub(host_data.get("incidents")) if isinstance(host_data.get("incidents"), dict) else None,
                "ci_id": None,  # filled in by the Entity Registry when it is present
            })
        return hosts

    def _build_inventory_services(self, inventory: dict | None = None) -> list[dict]:
        """``[{host, name, site, stage, ci_id, host_ci_id}]`` — one entry per service
        instance (``hosts[].services[]`` of the generated inventory)."""
        inventory = inventory if inventory is not None else self._load_generated_inventory()
        if not inventory:
            return []
        all_hosts = (inventory.get("all") or {}).get("hosts") or {}
        children = (inventory.get("all") or {}).get("children") or {}
        host_groups: dict[str, set[str]] = {}
        for group_name, group_data in children.items():
            for host_name in (group_data.get("hosts") or {}).keys():
                host_groups.setdefault(host_name, set()).add(group_name)
        out: list[dict] = []
        for host_name, host_data in all_hosts.items():
            groups = host_groups.get(host_name, set()) | set(host_data.get("ansible_groups") or [])
            site = next((g[len("site_"):] for g in sorted(groups) if g.startswith("site_")), None)
            stage = next((g[len("stage_"):] for g in sorted(groups) if g.startswith("stage_")), None)
            for entry in host_data.get("services") or []:
                name = entry.get("name") if isinstance(entry, dict) else entry
                if not name:
                    continue
                out.append({"host": host_name, "name": str(name), "site": site, "stage": stage,
                            "ci_id": None, "host_ci_id": None})
        return out

    #: Max items per ``entity_registry:identify`` request (one 10 s round trip each).
    _IDENTIFY_CHUNK = 500

    async def _attach_ci_ids(self, hosts: list[dict], services: list[dict] | None = None) -> None:
        """Ask the Entity Registry for every host's — and service instance's — CI
        UUID (best effort) and remember them in ``self._ci_map``.

        Hosts: ``iac.host`` (inventory key), ``pve.vm`` (node/vmid for managed
        guests — survives a rename) and ``fqdn``. Services: ``iac.service =
        "<host>/<service>"`` (registry ≥ 0.3.0; an older registry rejects the scheme →
        ``ci_id`` stays None, no error). Afterwards every service with both ids is
        related ``runs_on`` its host (fire-and-forget). No registry → no ci_id; the
        next publish fills it in.
        """
        services = services if services is not None else []
        request = getattr(self.ctx, "request", None)
        if request is None:  # core API < 1.4
            return
        items = []
        for host in hosts:
            tf = host.get("terraform") or {}
            identifiers = {"iac.host": host["name"]}
            if tf.get("node_name") and tf.get("vm_id"):
                identifiers["pve.vm"] = f"{tf['node_name']}/{tf['vm_id']}"
            if "." in (host.get("hostname") or ""):
                identifiers["fqdn"] = host["hostname"]
            attributes = {
                k: v for k, v in {
                    "ip": host.get("ip"), "site": host.get("site"),
                    "stage": host.get("stage"), "groups": host.get("groups"),
                }.items() if v
            }
            items.append({
                "entity_type": host["entity_type"], "identifiers": identifiers,
                "display_name": host["name"], "attributes": attributes,
                "source": "iac-orchestrator",
            })
        for svc in services:
            items.append({
                "entity_type": "service",
                "identifiers": {"iac.service": f"{svc['host']}/{svc['name']}"},
                "display_name": f"{svc['name']} @ {svc['host']}",
                "attributes": {k: v for k, v in {
                    "host": svc["host"], "site": svc.get("site"), "stage": svc.get("stage"),
                }.items() if v},
                "source": "iac-orchestrator",
            })

        results: list[dict] = []
        for start in range(0, len(items), self._IDENTIFY_CHUNK):
            chunk = items[start:start + self._IDENTIFY_CHUNK]
            reply = await request(
                "entity_registry:identify", {"items": chunk},
                reply_topic="entity_registry:identified", timeout=10,
            )
            if not reply or not reply.get("ok"):
                # Typical at boot: the registry answers ``ok: False, "database not
                # ready"`` for a few seconds. Remember it so the boot chain retries
                # and ``publish_maintenance`` does not wipe the consumers' windows.
                self._registry_ok = False
                log.info("IAC: Entity Registry not available — inventory published without ci_id.")
                return
            results.extend(reply.get("results") or [])
        self._registry_ok = True

        conflicts = 0
        rejected_services = 0
        ci_map: dict[tuple, str] = {}
        host_results, svc_results = results[:len(hosts)], results[len(hosts):]
        for host, result in zip(hosts, host_results):
            if result.get("ok"):
                host["ci_id"] = result.get("uuid")
                if host["ci_id"]:
                    ci_map[("host", host["name"])] = host["ci_id"]
                conflicts += 1 if result.get("conflict") else 0
            else:
                log.warning(f"IAC: Entity Registry rejected host '{host['name']}': {result.get('error')}")
        for svc, result in zip(services, svc_results):
            if result.get("ok") and result.get("uuid"):
                svc["ci_id"] = result["uuid"]
                ci_map[("service", svc["host"], svc["name"])] = svc["ci_id"]
                conflicts += 1 if result.get("conflict") else 0
            else:
                rejected_services += 1
            svc["host_ci_id"] = ci_map.get(("host", svc["host"]))
        if rejected_services:
            # Registry < 0.3.0 does not know the ``iac.service`` scheme — not an error.
            log.info(f"IAC: Entity Registry did not identify {rejected_services} service instance(s) "
                     "(scheme iac.service needs registry >= 0.3.0).")
        if conflicts:
            log.warning(
                f"IAC: Entity Registry reported {conflicts} identity conflict(s) — "
                "review them in the Registry UI."
            )
        self._ci_map = ci_map
        self._relate_services(services)

    def _relate_services(self, services: list[dict]) -> None:
        """``entity_registry:relate`` service → host (``runs_on``) for every service
        instance that has both ids (idempotent on the registry side)."""
        for svc in services:
            if svc.get("ci_id") and svc.get("host_ci_id"):
                try:
                    self.ctx.emit("entity_registry:relate", {
                        "from_uuid": svc["ci_id"], "to_uuid": svc["host_ci_id"],
                        "relation": "runs_on", "source": "iac-orchestrator",
                    })
                except Exception as exc:
                    log.debug(f"IAC: relate emit failed for {svc.get('name')}: {exc}")

    def _register_servers(self, hosts: list[dict]) -> None:
        """Push every host into the Server Manager (read-only there, we are the SSoT)."""
        for host in hosts:
            tf = host.get("terraform") or {}
            if host["entity_type"] == "hypervisor":
                server_type = "physical"
            elif tf.get("vm_id"):
                server_type = "container"  # Proxmox LXC — the IaC default guest type
            else:
                server_type = "vm"
            self.ctx.emit("server_manager:register_server", {
                "source": "iac-orchestrator",
                "external_id": host["name"],
                "name": host["name"],
                "hostname": host.get("hostname"),
                "environment_id": f"{host.get('site') or 'unknown'}:{host.get('stage') or 'prod'}",
                "server_type": server_type,
                "status": "active",
                "writeback": False,
                "ci_id": host.get("ci_id"),
                "tags": sorted(
                    g for g in host.get("groups", []) if not g.startswith(("site_", "stage_"))
                )[:25],
                "notes": "Managed by the IaC orchestrator (SSoT) — edit in the IaC repository.",
            })

    async def emit_iac_inventory_updated(self) -> None:
        """Publish the current managed host list.

        1. ``iac:inventory_updated`` — generic ``{hosts: [...]}`` for any plugin
           (docker-manager, monitoring, ...), now with the Entity Registry
           ``ci_id`` per host and WITHOUT credentials in ``terraform``.
        2. ``server_manager:register_server`` per host — the Server Manager
           lists IaC hosts read-only, keyed by (iac-orchestrator, <host key>).
        Both degrade gracefully when the target plugin is absent.
        """
        try:
            inventory = await off_loop(self._load_generated_inventory)
            hosts = await off_loop(self._build_inventory_hosts, inventory) if inventory else []
            if not hosts:
                return
            services = await off_loop(self._build_inventory_services, inventory)
            await self._attach_ci_ids(hosts, services)
            self.ctx.emit("iac:inventory_updated", {"hosts": hosts, "services": services})
            self._register_servers(hosts)
            with_ci = sum(1 for h in hosts if h.get("ci_id"))
            log.debug(f"IAC: Published inventory — {len(hosts)} host(s), {with_ci} with ci_id, "
                      f"{len(services)} service instance(s).")
        except Exception as exc:
            log.error(f"IAC: Failed to publish inventory: {exc}")

    # ------------------------------------------------------------------
    # Maintenance windows (plugin 1.6, core API 1.13)
    # ------------------------------------------------------------------

    #: Snapshot key (``iac_orchestrator_state``) of the effective windows read model.
    MAINTENANCE_SNAPSHOT = "snapshot:maintenance_effective"

    async def publish_maintenance(self) -> bool:
        """Resolve the effective maintenance windows of every hypervisor, host and
        service (controller tree + cloned ``service.yml`` files) and

        1. emit ``maintenance:windows_published`` **locally** (``replaces: true``) —
           the transport rule: consumers persist in the shared DB, no ``cluster=True``;
        2. store the read model (items incl. those without ci_id, the default switches)
           as snapshot ``maintenance_effective`` so every instance can serve the UI.

        When the last ``entity_registry:identify`` failed (registry booting), the
        bus event is **held back**: with ``replaces: true`` an empty set would wipe
        every consumer's windows until the next publish. The snapshot is still
        refreshed. Returns True when the event was emitted.

        Runner instances only (needs the working trees). Never raises.
        """
        try:
            controller_root = self.base_git_dir / "iac_controller"
            if not controller_root.is_dir():
                log.debug("MAINTENANCE: no iac_controller checkout — nothing to publish.")
                return False
            items = await off_loop(
                mres.resolve_all, controller_root, [self.config.services_dir],
                dict(getattr(self, "_ci_map", None) or {}),
            )
            defaults = await off_loop(mres.default_switches, controller_root)
            now = mw.utcnow()
            snapshot = {"items": items, "defaults": defaults, "published_at": mw.iso(now)}
            await off_loop(self.db.update_state, self.MAINTENANCE_SNAPSHOT, snapshot, "")
            if items and getattr(self, "_registry_ok", None) is False:
                log.info(
                    f"MAINTENANCE: Entity Registry unavailable — {len(items)} item(s) resolved "
                    "but windows_published held back (an empty set would wipe the consumers)."
                )
                return False
            payload = mres.windows_published_payload(items, now=now)
            self.ctx.emit(mw.TOPIC_WINDOWS_PUBLISHED, payload)
            log.info(
                f"MAINTENANCE: published {len(payload['items'])} item(s) with ci_id "
                f"({len(items)} resolved, {len(defaults)} site/stage default(s))."
            )
            return True
        except Exception as exc:
            log.error(f"MAINTENANCE: publish failed: {exc}")
            return False

    def end_override_for(self, job_id: int | None) -> bool:
        """Emit ``maintenance:override_ended`` for the job's override — exactly once
        (the id is taken atomically from the row). Called on every terminal path:
        pipeline end, abort, orphan sweep, container recovery. Sync and thread-safe
        (``ctx.emit`` hops onto the loop since core 1.7)."""
        if getattr(self, "queue", None) is None or job_id in (None, -1, 0):
            return False
        try:
            override_id = self.queue.clear_override(int(job_id))
        except Exception as exc:
            log.debug(f"MAINTENANCE: clear_override failed for #{job_id}: {exc}")
            return False
        if not override_id:
            return False
        try:
            self.ctx.emit(mw.TOPIC_OVERRIDE_ENDED, mres.override_ended_payload(
                override_id, now=mw.utcnow(), linger_minutes=int(self.config.maintenance_linger_minutes)))
            log.info(f"[MAINTENANCE] Override {override_id} ended.")
            return True
        except Exception as exc:
            log.warning(f"MAINTENANCE: override_ended emit failed for {override_id}: {exc}")
            return False

    # ------------------------------------------------------------------
    # Service reconcile (1.8): deferred detections re-queued when the blocking job ends
    # ------------------------------------------------------------------

    def reconcile_service_excluded(self, service_name) -> bool:
        """``True`` when the setting ``service_reconcile_exclude_services`` lists the service.
        Such a service is never dispatched by service reconcile — not by the rule, not by an
        operator approval, not by the deferred drain. Without a readable setting (older
        config, tests) the built-in default (``aac-hermes-agent``) applies."""
        excluded = getattr(getattr(self, "config", None), "service_reconcile_exclude_services", None)
        if not isinstance(excluded, (set, frozenset, list, tuple, str)):
            excluded = DEFAULT_EXCLUDE_SERVICES
        return is_excluded(service_name, normalize_service_names(excluded))

    def drain_deferred_reconcile(self) -> list[int]:
        """Re-queue every *deferred* service-reconcile record (its ``single_service`` job was
        refused as DuplicateJob while the same service was queued/running). Idempotent and
        cluster-safe: a record that still collides stays deferred (``waiting_for_job`` is
        refreshed), a queued one is removed. Sync — call from a thread or a terminal hook.
        Returns the ids of the jobs it queued."""
        store = getattr(self, "reconcile_store", None)
        enqueue = getattr(self, "enqueue_pipeline", None)
        if store is None or not callable(enqueue):
            return []
        try:
            deferred = store.deferred()
        except Exception as exc:
            log.debug(f"RECONCILE: reading deferred records failed: {exc}")
            return []
        queued: list[int] = []
        for record in deferred:
            payload = dict(record.get("payload") or {})
            if not payload.get("service_name"):
                store.remove(record["id"])
                continue
            if self.reconcile_service_excluded(payload.get("service_name")):
                # The exclude list may have changed after the record was deferred — an
                # excluded service never leaves the store as a job.
                store.remove(record["id"])
                log.warning(f"RECONCILE: deferred {record.get('service')} ({record.get('stage')}) dropped — service is "
                            f"excluded from automatic deploys (service_reconcile_exclude_services).")
                continue
            try:
                job_id = enqueue(payload, requested_by="controller-diff")
            except DuplicateJob as exc:
                if exc.existing_id != record.get("waiting_for_job"):
                    store.update(record["id"], waiting_for_job=exc.existing_id,
                                 reason=f"waiting for job #{exc.existing_id}" if exc.existing_id else "waiting for the active job")
                continue
            except Exception as exc:
                log.warning(f"RECONCILE: re-queue of deferred {record.get('service')} ({record.get('stage')}) failed: {exc}")
                store.update(record["id"], status="pending", reason=f"re-queue failed: {type(exc).__name__}: {exc}")
                continue
            store.remove(record["id"])
            queued.append(int(job_id) if job_id is not None else -1)
            log.info(f"RECONCILE: deferred {record.get('service')} ({record.get('stage')}) re-queued as job #{job_id}.")
        return queued

    def on_job_terminal(self, job_id: int | None) -> None:
        """Terminal hook for jobs the queue closes on its own (orphan sweep): end the
        maintenance override and drain deferred service-reconcile records."""
        try:
            self.end_override_for(job_id)
        finally:
            try:
                self.drain_deferred_reconcile()
            except Exception as exc:
                log.debug(f"RECONCILE: drain after job #{job_id} failed: {exc}")

    # ------------------------------------------------------------------
    # Notification helpers — use messaging:outbound instead of system:notify
    # ------------------------------------------------------------------

    def _notify(
        self,
        title: str,
        body: str,
        severity: str,
        *,
        notification_id: str | None = None,
        toast: bool = True,
        persist: bool = True,
        broadcast: bool = False,
    ) -> None:
        """Emit a notification via the Messaging Gateway.

        ``broadcast=True`` routes to all registered adapters (e.g. Discord).
        ``broadcast=False`` (default) targets only the internal UI bell.
        """
        from core.api import OutboundMessage, MessageSeverity
        _sev = {
            "positive": MessageSeverity.SUCCESS,
            "negative": MessageSeverity.ERROR,
            "warning":  MessageSeverity.WARNING,
            "info":     MessageSeverity.INFO,
        }
        meta: dict = {"toast": toast, "persist": persist}
        if notification_id:
            meta["notification_id"] = notification_id
        msg = OutboundMessage(
            title=title,
            body=body,
            severity=_sev.get(severity, MessageSeverity.INFO),
            source_plugin_id="lyndrix.plugin.iac_orchestrator",
            target_provider=None if broadcast else "system",
            metadata=meta,
        )
        self.ctx.emit("messaging:outbound", msg.model_dump(mode="json"))

    def _notify_clear(self, notification_id: str) -> None:
        """Remove a notification from the UI bell by ID."""
        from core.api import OutboundMessage, MessageSeverity
        msg = OutboundMessage(
            title="",
            body="",
            severity=MessageSeverity.INFO,
            source_plugin_id="lyndrix.plugin.iac_orchestrator",
            target_provider="system",
            metadata={"action": "clear", "notification_id": notification_id},
        )
        self.ctx.emit("messaging:outbound", msg.model_dump(mode="json"))

    async def run_pipeline(self, payload: dict, job_id: int | None = None):
        """Execute a pipeline. ``job_id`` is set when a :class:`JobWorker` claimed a
        QUEUED row (cluster control plane) — the row then already exists and is
        RUNNING; without it (legacy direct call) the job row is created here."""
        if job_id and (payload.get("pipeline_type") == "repo_sync"):
            return await self._run_repo_sync_job(job_id)
        if not payload.get("pipeline_type") and payload.get("object_kind") == "push":
            name, ref = payload.get("project", {}).get("name"), payload.get("ref", "")
            if name and ref.startswith("refs/heads/"):
                payload.update({"pipeline_type": "single_service", "service_name": name, "service_branch": ref.replace("refs/heads/", "")})

        pipeline_type = payload.get("pipeline_type", "connectivity")
        # The provision pipeline also runs Ansible (root compliance bootstrap +
        # host rollout hand-off), so it is not solely Terraform: it is named
        # 'host_provision'. Accept the legacy 'terraform_provision' name for
        # backwards compatibility (old webhooks/buttons keep working).
        if pipeline_type == "terraform_provision":
            pipeline_type = "host_provision"
        payload["pipeline_type"] = pipeline_type
        single_key = None
        terraform_key = None
        rollout_key = None

        # RUNNING rows for the guards below, read ONCE and off the event loop. The
        # query is synchronous SQLAlchemy/pymysql; a pooled connection whose peer went
        # silent (DB VIP move, dropped conntrack) only fails after the kernel's TCP
        # retransmit timeout (~16 min) — on the loop that also froze the core's
        # cluster heartbeat, so the runner was reported dead and every instance
        # showed "No runner instance online" while the job sat at "Claimed by …"
        # (prod job #1387, 2026-11-11 12:32–12:48).
        running_jobs: list | None = None

        async def _running():
            nonlocal running_jobs
            if running_jobs is None:
                running_jobs = await off_loop(self.db.get_jobs_by_status, "RUNNING")
            return running_jobs

        # Every key reserved below is recorded under this run's owner token, so it
        # is released exactly once and only by this run (_release_dispatch_keys).
        dispatch_owner = object()

        # Prevent concurrent bulk rollouts and duplicate single_service runs for the same service.
        async with self._pipeline_dispatch_lock:
            if pipeline_type == "rollout":
                incoming_limit = str(payload.get("limit") or "").strip().lower()
                rollout_key = f"rollout:{incoming_limit}" if (incoming_limit and incoming_limit != "all") else "rollout:all"
                # Combine DB RUNNING jobs with in-flight keys reserved this dispatch
                # but not yet marked RUNNING (closes the create_job TOCTOU window).
                # Exclude this job's own row: a job claimed from the queue is already
                # RUNNING with tag rollout:<host> (or "rollout"), so counting it made
                # every queued rollout block itself ("rollout for '<host>' already
                # running", ABORTED without logs) — the same j.id != job_id rule the
                # single_service / host / infra guards below use.
                active_rollout_types = {
                    str(j.pipeline_type or "")
                    for j in await _running()
                    if str(j.pipeline_type or "").startswith("rollout") and j.id != job_id
                } | set(self._active_rollout_keys)
                if active_rollout_types:
                    if not incoming_limit or incoming_limit == "all":
                        # Global (no-limit) rollout: block if ANY rollout is in flight.
                        log.warning("ENGINE: A rollout is already in progress — global rollout blocked.")
                        return await off_loop(self._skip_claimed, job_id, "a rollout is already in progress", True)
                    # Host-scoped rollout: block if the SAME host is already rolling out.
                    if rollout_key in active_rollout_types:
                        log.warning(f"ENGINE: Rollout for host '{incoming_limit}' is already running — duplicate blocked.")
                        return await off_loop(self._skip_claimed, job_id, f"rollout for '{incoming_limit}' already running", True)
                    # Also block if a global (no-limit) rollout is in flight to avoid conflicts.
                    if "rollout:all" in active_rollout_types or "rollout" in active_rollout_types:
                        log.warning(f"ENGINE: Global rollout in progress — host rollout for '{incoming_limit}' blocked.")
                        return await off_loop(self._skip_claimed, job_id, "global rollout in progress", True)
                self._reserve_dispatch_key(self._active_rollout_keys, rollout_key, dispatch_owner)
            if pipeline_type == "single_service":
                service_name = str(payload.get("service_name") or "").strip().lower()
                if service_name:
                    payload["service_name"] = service_name
                    single_key = f"single_service:{service_name}"
                    if single_key in self._active_single_service_keys:
                        log.warning(f"ENGINE: Duplicate single_service pipeline ignored for '{service_name}' (in-memory lock).")
                        self._notify("Pipeline Ignored", f"A deployment for {service_name} is already being started.", "warning")
                        return await off_loop(self._skip_claimed, job_id, f"deployment for {service_name} already starting", True)

                    active_service_jobs = [
                        j for j in await _running()
                        if j.pipeline_type == single_key and j.id != job_id
                    ]
                    if active_service_jobs:
                        log.warning(f"ENGINE: Duplicate single_service pipeline ignored for '{service_name}'.")
                        self._notify("Pipeline Ignored", f"A deployment for {service_name} is already running.", "warning")
                        return await off_loop(self._skip_claimed, job_id, f"deployment for {service_name} already running", True)

                    self._reserve_dispatch_key(self._active_single_service_keys, single_key, dispatch_owner)
            if pipeline_type in ("host_provision", "bootstrap_compliance", "init_host", "compliance", "state_check"):
                host_name = str(
                    payload.get("host_name")
                    or payload.get("test_host")
                    or payload.get("limit")
                    or ""
                ).strip().lower()
                if not host_name:
                    log.warning(f"ENGINE: {pipeline_type} ignored (missing host_name).")
                    self._notify("Pipeline Ignored", f"{pipeline_type} requires host_name.", "warning")
                    return await off_loop(self._skip_claimed, job_id, f"{pipeline_type} requires host_name")
                payload["host_name"] = host_name
                terraform_key = f"{pipeline_type}:{host_name}"
                if terraform_key in self._active_terraform_host_keys:
                    log.warning(f"ENGINE: Duplicate {pipeline_type} ignored for '{host_name}' (in-memory lock).")
                    self._notify("Pipeline Ignored", f"A {pipeline_type} run for {host_name} is already being started.", "warning")
                    return await off_loop(self._skip_claimed, job_id, f"{pipeline_type} for {host_name} already starting", True)

                active_tf_jobs = [
                    j for j in await _running()
                    if j.pipeline_type == terraform_key and j.id != job_id
                ]
                if active_tf_jobs:
                    log.warning(f"ENGINE: Duplicate {pipeline_type} ignored for '{host_name}'.")
                    self._notify("Pipeline Ignored", f"A {pipeline_type} run for {host_name} is already running.", "warning")
                    return await off_loop(self._skip_claimed, job_id, f"{pipeline_type} for {host_name} already running", True)
                self._reserve_dispatch_key(self._active_terraform_host_keys, terraform_key, dispatch_owner)
            if pipeline_type in ("infra_plan", "infra_apply"):
                active_infra_jobs = [
                    j for j in await _running()
                    if str(j.pipeline_type or "").startswith(("infra_plan", "infra_apply")) and j.id != job_id
                ]
                if active_infra_jobs:
                    log.warning("ENGINE: An infrastructure plan/apply is already in progress.")
                    self._notify("Pipeline Ignored", "An infrastructure plan/apply is already running.", "warning")
                    return await off_loop(self._skip_claimed, job_id, "an infrastructure plan/apply is already running", True)

        # _execute_dispatched releases the keys as soon as the job's row is final
        # (before its post-run work), so a follow-up claimed in that moment is not
        # bounced by its predecessor's key (staging 2026-11-16, #45 → #49). This
        # finally is the safety net — also when the pipeline set-up raises before
        # its own try/finally is reached (job row, strategy, log bridge, notify) and
        # for a detached job. A leaked key blocks that target on this instance until
        # the process restarts. Releasing twice is a no-op.
        owner_token = _dispatch_owner_ctxvar.set(dispatch_owner)
        try:
            self._guard_bounces.pop(job_id, None)
            await self._execute_dispatched(payload, job_id, pipeline_type)
        finally:
            _dispatch_owner_ctxvar.reset(owner_token)
            await self._release_dispatch_keys(dispatch_owner)

    def _reserve_dispatch_key(self, keys: set, key: str, owner) -> None:
        """Reserve ``key`` in ``keys`` (one of the ``_active_*_keys`` sets) for the run
        ``owner``. Call only under ``_pipeline_dispatch_lock``, after the guard found it free."""
        keys.add(key)
        self.__dict__.setdefault("_dispatch_keys_by_owner", {}).setdefault(owner, []).append((keys, key))

    async def _release_dispatch_keys(self, owner) -> None:
        """Release every dispatch key the run ``owner`` reserved. Idempotent: the
        keys are taken out of the owner's record, so a second call — or a call after
        the key was reserved again by the next job for the same target — removes
        nothing that belongs to someone else."""
        if owner is None:
            return
        async with self._pipeline_dispatch_lock:
            for keys, key in self.__dict__.setdefault("_dispatch_keys_by_owner", {}).pop(owner, ()):
                keys.discard(key)

    async def _execute_dispatched(self, payload: dict, job_id: int | None, pipeline_type: str):
        """Run a pipeline that passed the dispatch guard of :meth:`run_pipeline`
        (which owns and releases the in-memory dispatch keys)."""
        # Safely increment running job counter
        self.state["running_jobs"] = self.state.get("running_jobs", 0) + 1
        self.state["is_running"] = self.state["running_jobs"] > 0

        # Resolve the polymorphic strategy for this pipeline type (factory).
        # It owns the DB tag and the type-specific stage assembly below.
        strategy = get_pipeline_strategy(pipeline_type)
        db_type = strategy.db_tag(payload)

        if job_id:
            # Claimed from the queue: the row exists (RUNNING, owned by this instance).
            current_job_id = job_id
            self.push_progress(current_job_id, progress=0, current_step="Pending Start")
        else:
            current_job_id = await off_loop(self.db.create_job, db_type)

        # FILE LOGGING SETUP. Tag this execution context with the job id so the
        # bridge persists only this job's records (concurrent pipelines share the
        # "IaC:Engine" logger), and bind the same id to the handler. The same lines
        # also go to the database (JobLogWriter) so every instance can serve them.
        _job_ctx_token = _job_id_ctxvar.set(current_job_id)
        _writer = self._log_writer(current_job_id)
        # Known secrets first, then the bridge: no line of this job is stored unmasked.
        await self._prime_redactor(current_job_id)
        bridge = JobFileLogBridge(self.config.get_log_path(current_job_id), job_id=current_job_id,
                                  sink=_writer.append if _writer else None,
                                  redact=lambda line, _jid=current_job_id: self._redact(_jid, line))
        logging.getLogger("IaC:Engine").addHandler(bridge)
        final_status = "FAILED"
        parked = False  # set by the JobParked handler (maintenance windows, 1.6)
        detached = False  # cancelled without an abort request: the job lives on (OC-10)

        log.info("[SYSTEM] Pipeline Started")
        log.info(f"[SYSTEM] Job #{current_job_id} registered in database.")

        # Capture run timing so duration can be reported on success/failure and
        # the "started_at" timestamp stays consistent across the three envelopes.
        _run_start_mono = time.monotonic()
        _run_start_ts = datetime.now(timezone.utc).isoformat()
        pipeline_label = _pipeline_label_with_target(pipeline_type, payload)
        # Explicit dry-run (payload ``dry_run``): every Ansible stage of this job runs
        # with --check and no deploy state is persisted. Independent of auto_apply,
        # which only gates infrastructure applies (Terraform, rule-engine actions).
        dry_run = _payload_dry_run(payload)
        self._set_job_mode(current_job_id, dry_run)
        if dry_run:
            pipeline_label = f"{pipeline_label} (Dry-Run)"
            log.warning(
                "[SYSTEM] DRY-RUN job: Ansible runs with --check, Terraform only plans "
                "(no apply, no state import); nothing is changed and no deploy state is persisted."
            )

        # Sticky "started" notification routed through the central router.
        # The same notification_id will be upserted by later succeeded/failed
        # envelopes so the bell entry updates in place.
        self.ctx.notify(
            "deployment_started",
            payload={
                "message":        f"Pipeline #{current_job_id} is starting…",
                "job_id":         current_job_id,
                "pipeline_type":  pipeline_type,
                "pipeline_label": pipeline_label,
                "service_name":   payload.get("service_name"),
                "service_branch": payload.get("service_branch"),
                "host_name":      payload.get("host_name"),
                "trigger":        "Manual" if payload.get("manual") else "Webhook",
                "started_at":     _run_start_ts,
                "embed_fields":   _build_started_fields(
                    current_job_id, pipeline_type, payload, _run_start_ts
                ),
            },
            notification_id=f"job_{current_job_id}",
            title=f"🚀 Pipeline #{current_job_id} — {pipeline_label}",
            body="Pipeline is starting…",
            severity="info",
        )

        context = {"payload": payload, "job_id": current_job_id, "db_type": db_type, "dry_run": dry_run}

        # Shared prefix: sync the core repos, generate inventory, optionally
        # commit it back — one critical section (StatePrepareStage). The strategy
        # supplies the type-specific suffix.
        prefix = [
            SyncRepoStage("iac_controller"),
            SyncRepoStage("inventory_state"),
            SyncRepoStage("config_engine"),
            SyncRepoStage("aac_factory"),
        ]
        if strategy.sync_infra_engine:
            prefix.append(SyncRepoStage("infra_engine"))
        prefix.append(NativeGenerateStage())
        # Pipelines that own the rule engine publish what they generated (diff-only,
        # incl. .terraform_runs/, message carries the iac-controller SHA). See
        # PipelineStrategy.commit_state for why the others must not.
        if strategy.commit_state:
            prefix.append(PublishInventoryStateStage())
        pipeline = [StatePrepareStage(prefix)]

        # Type-specific stages (polymorphic strategy replaces the if/elif ladder).
        # Off the loop: building them reads the service catalog / tfvars files.
        pipeline.extend(await off_loop(strategy.build_stages, self, payload, context))

        try:
            # host_provision organizes stages into named tasks with tracking.
            if strategy.organizes_tasks:
                tasks = self._organize_host_provision_tasks(pipeline, context)
                await self._execute_tasks(current_job_id, tasks, context)
            else:
                # Legacy execution for other pipeline types
                total_stages = len(pipeline)
                for idx, stage in enumerate(pipeline):
                    pct = int((idx / total_stages) * 50)
                    self._mark_stage(current_job_id, idx, total_stages, stage, pct, f"Stage: {stage.name}")
                    
                    log.info(f"--- STAGE: {stage.name} ---")
                    res = await stage.run(self, context)
                    if not res.success:
                        raise RuntimeError(f"Stage '{stage.name}' failed: {res.message}")
                    
                    if context.get("stop_pipeline"):
                        log.info("[SYSTEM] Pipeline stopped gracefully by a stage.")
                        break
            
            log.info("[SYSTEM] Pipeline completed successfully.")
            final_status = "SUCCESS"
            self.state["last_deployment"] = final_status
            self.push_progress(
                current_job_id, progress=100,
                current_step="Completed (Dry-Run, nothing changed)" if dry_run else "Completed Successfully",
            )

            # Upsert the sticky bell entry in-place with the success result.
            if pipeline_type == "single_service":
                service_name = str(payload.get("service_name") or "unknown-service")
                service_branch = str(payload.get("service_branch") or "main")
                success_message = (
                    f"Service '{service_name}' "
                    + ("dry-run (--check) passed, nothing changed " if dry_run else "deployed successfully ")
                    + f"(branch: {service_branch}, job #{current_job_id})."
                )
            else:
                success_message = (
                    "Dry-run completed (--check), nothing changed." if dry_run else "Completed successfully."
                )
            duration_secs = int(time.monotonic() - _run_start_mono)
            self.ctx.notify(
                "deployment_succeeded",
                payload={
                    "message":        success_message,
                    "job_id":         current_job_id,
                    "pipeline_type":  pipeline_type,
                    "pipeline_label": pipeline_label,
                    "service_name":   payload.get("service_name"),
                    "service_branch": payload.get("service_branch"),
                    "host_name":      payload.get("host_name"),
                    "duration_secs":  duration_secs,
                    "started_at":     _run_start_ts,
                    "embed_fields":   _build_success_fields(
                        current_job_id, pipeline_type, payload, duration_secs
                    ),
                },
                notification_id=f"job_{current_job_id}",
                title=f"✅ Pipeline #{current_job_id} — {pipeline_label}",
                body=success_message,
                severity="success",
            )
        except asyncio.CancelledError:
            if current_job_id in self.__dict__.setdefault("_abort_requested", set()):
                # Abort (do_abort → worker.cancel): the row is closed as ABORTED by the
                # finally below; the containers are killed by abort_job(). A stop
                # for the runtime limit closes it as FAILED with its reason instead.
                final_status, stop_reason = self._stop_verdict(current_job_id)
                self.state["last_deployment"] = final_status
                if stop_reason:
                    log.error(f"[SYSTEM] Pipeline stopped: {stop_reason}.")
                    self.push_progress(current_job_id, progress=None, current_step=stop_reason)
                else:
                    log.warning("[SYSTEM] Pipeline aborted.")
            else:
                # Any other cancellation — plugin reload/disable, a draining
                # instance, a job that was closed elsewhere: the containers keep
                # running, so this is NOT the end of the job. No terminal status,
                # the maintenance override stays; the next runner start re-attaches
                # to the containers and closes the job from all of them (OC-10).
                detached = True
                stage = self.__dict__.setdefault("_job_stage", {}).get(current_job_id)
                where = f"stage {stage[0]}/{stage[1]} ({stage[2]})" if stage else "start-up"
                why = getattr(self, "detaching", None) or "stopping"
                log.warning(f"[SYSTEM] Runner is {why} — pipeline detached at {where}; running containers "
                            "are left alone. The next runner start re-attaches or closes the job.")
                # Written by the progress writer's own task (the core cancels this
                # one); IaCService.shutdown waits for it (flush_for_shutdown).
                self.push_progress(
                    current_job_id, progress=None,
                    current_step=f"Runner reloading — detached at {where}; containers keep running")
            raise
        except JobParked as parked_exc:
            # Maintenance windows (1.6): the policy stage parked the job as SCHEDULED
            # (row already updated, claim released). No terminal status, no override.
            parked = True
            log.info(f"[SYSTEM] Deployment scheduled for {mw.iso(parked_exc.not_before)} ({parked_exc.reason})")
            # The row is SCHEDULED now and its claim released — this describes a
            # row we gave up on purpose, hence the one unfenced progress write.
            await off_loop(self.write_progress_now, current_job_id, 0,
                           f"Scheduled for {mw.iso(parked_exc.not_before)}", fenced=False)
            self.ctx.notify(
                "deployment_started",
                payload={
                    "message":        f"Pipeline #{current_job_id} scheduled for {mw.iso(parked_exc.not_before)}.",
                    "job_id":         current_job_id,
                    "pipeline_type":  pipeline_type,
                    "pipeline_label": pipeline_label,
                    "service_name":   payload.get("service_name"),
                    "service_branch": payload.get("service_branch"),
                    "not_before":     mw.iso(parked_exc.not_before),
                    "reason":         parked_exc.reason,
                    "started_at":     _run_start_ts,
                },
                notification_id=f"job_{current_job_id}",
                title=f"⏳ Pipeline #{current_job_id} — {pipeline_label}",
                body=f"Scheduled for the next maintenance window ({mw.iso(parked_exc.not_before)}).",
                severity="info",
            )
        except Exception as e:
            import traceback
            error_detail = str(e) if str(e) else f"{type(e).__name__}: (no message)"
            # Leaves the plugin (bell, Discord, …): masked and capped like the log.
            error_detail = self._redact(current_job_id, error_detail)[:500]
            log.error(f"!!! [FATAL] {error_detail}")
            log.debug(f"Exception traceback:\n{traceback.format_exc()}")
            final_status = "FAILED"
            self.state["last_deployment"] = final_status
            self.push_progress(current_job_id, progress=None, current_step="Failed")
            
            # Upsert the sticky bell entry in-place with the failure result.
            if pipeline_type == "single_service":
                service_name = str(payload.get("service_name") or "unknown-service")
                service_branch = str(payload.get("service_branch") or "main")
                fail_message = (
                    f"Service '{service_name}' deployment failed "
                    f"(branch: {service_branch}, job #{current_job_id}): {error_detail}"
                )
            else:
                fail_message = error_detail
            duration_secs = int(time.monotonic() - _run_start_mono)
            self.ctx.notify(
                "deployment_failed",
                payload={
                    "message":        fail_message,
                    "job_id":         current_job_id,
                    "pipeline_type":  pipeline_type,
                    "pipeline_label": pipeline_label,
                    "service_name":   payload.get("service_name"),
                    "service_branch": payload.get("service_branch"),
                    "host_name":      payload.get("host_name"),
                    "error":          error_detail[:300],
                    "duration_secs":  duration_secs,
                    "started_at":     _run_start_ts,
                    "embed_fields":   _build_failed_fields(
                        current_job_id, pipeline_type, payload, duration_secs, error_detail
                    ),
                },
                notification_id=f"job_{current_job_id}",
                title=f"❌ Pipeline #{current_job_id} — {pipeline_label}",
                body=fail_message,
                severity="error",
            )
        finally:
            logging.getLogger("IaC:Engine").removeHandler(bridge)
            _job_id_ctxvar.reset(_job_ctx_token)
            self.state["running_jobs"] = max(0, self.state.get("running_jobs", 0) - 1)
            self.state["is_running"] = self.state["running_jobs"] > 0
            if not detached:
                # Free this job's dispatch keys BEFORE the terminal write: the queue
                # claims a follow-up for the same target (waiting_for) the moment the
                # row is final, and its dispatch guard must not find the key still
                # held while this job drains/cleans up below — it would bounce the
                # follow-up back up to _MAX_GUARD_BOUNCES times and then ABORT it
                # (staging #45 → #49). Until the row is final it is RUNNING, and that
                # alone keeps the target busy: claim_next skips every job whose key a
                # RUNNING row holds, and the guard's RUNNING-row check rejects it. A
                # parked job's row is already SCHEDULED (the queue may claim the next
                # job for the target right away). A detached job keeps its keys until
                # run_pipeline's finally: its containers are still running.
                await self._release_dispatch_keys(_dispatch_owner_ctxvar.get())
            if not parked and not detached:
                # Per-job result (never the shared last_deployment: concurrent pipelines
                # used to overwrite each other's final status through it). A parked job
                # is already SCHEDULED — writing a terminal status would un-park it; a
                # detached job is still running in its containers.
                # Off the loop — the write retries with pauses when the connection
                # is lost (up to 7.5 s) — and in order: the last progress first,
                # then the status, then the maintenance override (close_job_row).
                if not await off_loop(self.close_job_row, current_job_id, final_status):
                    if current_job_id in getattr(self.db, "unwritten_terminal", {}):
                        # The database did not take the write (review C5) — it is
                        # kept and stored by the worker once the database is back.
                        log.error(f"[SYSTEM] Job #{current_job_id}: result {final_status} could not be written — "
                                  "the database is unreachable; it is written as soon as it answers again.")
                    else:
                        # Conditional write (fencing): the row was closed or taken
                        # over elsewhere — the orphan sweep, an abort on another
                        # instance, a newer incarnation. Its state stands.
                        log.warning(f"[SYSTEM] Job #{current_job_id}: result {final_status} NOT written — "
                                    "the job was already closed or taken over elsewhere.")
                if pipeline_type == "single_service":
                    # The service key is free now: re-queue service-reconcile detections
                    # that were deferred because this job was active (1.8).
                    try:
                        await off_loop(self.drain_deferred_reconcile)
                    except Exception as exc:
                        log.debug(f"RECONCILE: drain after job #{current_job_id} failed: {exc}")
            self._sync_runners(current_job_id, force=True)
            await self._close_log_writer(current_job_id)
            if not detached:
                # A detached job's playbook may still read its inventory snapshot.
                await off_loop(self._cleanup_inventory_snapshot, current_job_id)
            self.__dict__.setdefault("_job_modes", {}).pop(current_job_id, None)
            self.__dict__.setdefault("_job_stage", {}).pop(current_job_id, None)
            self.__dict__.setdefault("_abort_requested", set()).discard(current_job_id)
            self.__dict__.setdefault("_stop_reasons", {}).pop(current_job_id, None)
            self.__dict__.setdefault("_redactors", {}).pop(current_job_id, None)
            await self._publish_snapshots()

    # NB: there is deliberately no "resume" of an interrupted bulk rollout any more
    # (audit OC-07 / OS-08). The old resume_bulk_rollout() rebuilt the stage from an
    # empty payload: a dry-run or --check-gated rollout was continued FOR REAL and a
    # host-scoped one was widened to every host. A job row does not record enough to
    # continue safely (which stage owned the pending list, the effective check mode
    # of a rule action, the remaining stages), so an interrupted rollout is closed
    # as FAILED "interrupted — re-trigger" (see interrupted_reason).

    async def interrupted_reason(self, job_id: int) -> str | None:
        """Why ``job_id`` cannot be reported as completed after a runner restart:
        its bulk rollout still lists services that were never deployed."""
        try:
            pending = await off_loop(self.db.get_pending_tasks, job_id)
        except Exception as exc:
            # Unknown is not "complete": never turn an unreadable row into SUCCESS.
            return f"Interrupted by a runner restart (pending services unreadable: {exc}) — re-trigger the pipeline"
        if not isinstance(pending, list) or not pending:
            return None
        return (f"Interrupted by a runner restart — {len(pending)} service(s) were not deployed; "
                "nothing is resumed automatically, re-trigger the rollout")

    # -- job mode (dry-run) -----------------------------------------------------------
    def _set_job_mode(self, job_id, dry_run: bool) -> None:
        self.__dict__.setdefault("_job_modes", {})[job_id] = bool(dry_run)

    async def _job_is_dry_run(self, job_id) -> bool:
        """Is ``job_id`` a dry-run job? The answer belongs to the JOB, not to the
        caller: it is registered from the persisted payload when the job starts
        and re-read from the job row on any path that did not go through there.
        Both executors ask this, so no stage can run a dry-run job for real by
        forgetting to pass a flag (audit OS-08). A row that cannot be read raises
        — an unknown mode never defaults to "real"."""
        modes = self.__dict__.setdefault("_job_modes", {})
        if job_id in modes:
            return modes[job_id]
        if not job_id or job_id == -1:
            return False        # no job row (legacy direct call): the caller's flags decide
        loader = getattr(getattr(self, "db", None), "get_job_payload", None)
        if loader is None:
            return False
        try:
            payload = await off_loop(loader, job_id)
        except Exception as exc:
            raise RuntimeError(
                f"Cannot determine the mode (dry-run or real) of job #{job_id}: {exc} — refusing to execute."
            ) from exc
        dry = _payload_dry_run(payload) if isinstance(payload, dict) else False
        modes[job_id] = dry
        return dry

    async def sync_core_repos(self):
        """Pull the core repositories (``repo_sync`` job).

        Under the state lock (audit OC-14): a sync resets the working trees to
        their remotes. Outside the lock it could run between a pipeline's
        generation and its publish — the generated inventory was wiped, the
        publish said "no changes" and the rule engine had nothing to act on.
        Must not be called with the lock held (the pipeline prefix syncs the
        repositories itself, see StatePrepareStage).
        """
        log.info("[SYSTEM] Initiating background sync for core repositories...")
        lock = getattr(self, "_state_publish_lock", None)
        if lock is not None and lock.locked():
            log.info("[SYSTEM] The repositories are in use (a pipeline prepares state, or another sync runs) — waiting.")
        async with (lock if lock is not None else contextlib.AsyncExitStack()):
            all_success = True
            for repo in ["iac_controller", "inventory_state", "config_engine", "aac_factory"]:
                success = await self.execute_git_sync(repo)
                if not success:
                    log.warning(f"Failed to sync {repo} during background operation.")
                    all_success = False
        if not all_success:
            log.warning("[SYSTEM] Core repository sync completed with failures. Check logs.")
        return all_success

    # ------------------------------------------------------------------
    # Cluster control plane (plugin ≥ 1.4): queue-aware helpers
    # ------------------------------------------------------------------

    #: How often the dispatch guard hands one claimed job back to the queue before
    #: it gives up on it (see _skip_claimed).
    _MAX_GUARD_BOUNCES = 3

    @property
    def _guard_bounces(self) -> dict:
        return self.__dict__.setdefault("_guard_bounce_counts", {})

    def _skip_claimed(self, job_id, reason: str, busy: bool = False):
        """The dispatch guard rejected a job the worker already claimed. Nothing of
        the job has run; the row must not stay RUNNING.

        ``busy`` — the target is occupied by another job. The claim skips such a
        job (``JobQueue.claim_next``), so this is the rare race of two runners
        claiming conflicting targets in the same moment. The job was accepted and
        is not dropped (audit OC-05): it goes back to the queue and is claimed
        again once the target is free. Bounded — a job the guard keeps rejecting
        (and every job rejected for another reason) is closed as ABORTED with the
        reason, as before.

        Synchronous database work: call it through ``off_loop``.
        """
        if not job_id:
            return None
        queue = getattr(self, "queue", None)
        if busy and queue is not None:
            bounces = self._guard_bounces
            bounces[job_id] = bounces.get(job_id, 0) + 1
            if bounces[job_id] <= self._MAX_GUARD_BOUNCES:
                token = getattr(queue, "claims", {}).get(job_id)
                if queue.release(job_id, token, f"Queued — waiting: {reason}"[:250]):
                    log.warning(f"ENGINE: job #{job_id} handed back to the queue ({reason}).")
                    return None
            bounces.pop(job_id, None)
        self.db.update_progress(job_id, progress=None, current_step=f"Skipped: {reason}"[:250])
        self.db.update_job(job_id, "ABORTED")
        return None

    def _log_writer(self, job_id):
        """The database log writer of ``job_id`` (created on first use; None without a queue)."""
        if self.queue is None or job_id in (None, -1, 0):
            return None
        writer = self._log_writers.get(job_id)
        if writer is None:
            writer = JobLogWriter(self.queue, job_id)
            try:
                writer.start(self.ctx.create_task)
            except Exception as exc:
                log.debug("Job log writer not started: %s", exc)
            self._log_writers[job_id] = writer
        return writer

    async def _close_log_writer(self, job_id):
        writer = self._log_writers.pop(job_id, None)
        if writer is not None:
            try:
                await writer.close()
            except Exception as exc:
                log.debug("Job log writer close failed: %s", exc)

    # -- redaction (audit OS-07) -----------------------------------------------------------
    def _redactor(self, job_id) -> SecretRedactor:
        return self.__dict__.setdefault("_redactors", {}).setdefault(job_id, SecretRedactor())

    def _redact(self, job_id, text: str) -> str:
        """Mask the job's secret values and credential-shaped text in ``text``."""
        try:
            return self._redactor(job_id).redact(text)
        except Exception:
            return "[log line withheld: redaction failed]"

    async def _prime_redactor(self, job_id) -> None:
        """Register the secret values this job can be given, read once and off the
        event loop: the plugin's secret slots, the webhook token and every stored
        git credential. Terraform secrets and the inventory's credential values
        are added where they are built/generated."""
        def _collect() -> list:
            from .settings_schema import SETTINGS_FIELDS, OrchestratorSettings

            # The root PUBLIC key is not a secret (and its text is all over tofu output).
            keys = [f.storage_key() for f in SETTINGS_FIELDS if f.sensitive and f.key != "iac_tf_ssh_key"]
            keys.append("gitlab_webhook_token")
            try:
                keys += [a for a in OrchestratorSettings(self.ctx, None).credential_aliases() if isinstance(a, str)]
            except Exception:
                pass
            values = []
            for key in keys:
                try:
                    values.append(self.ctx.get_secret(key))
                except Exception:
                    continue
            return values

        try:
            self._redactor(job_id).add_many(await off_loop(_collect))
        except Exception as exc:
            log.debug(f"redactor for job #{job_id} not primed from Vault: {exc}")

    def _register_inventory_secrets(self, job_id) -> int:
        """Add the credential-like values of the job's generated inventory (service
        ``config.secrets``, host vars such as ansible_password / vault_vars) — what
        ends up in rendered env files and therefore in a ``--diff``. Sync (YAML
        parse): call through ``off_loop``."""
        try:
            snapshot = self._job_inventory_snapshot_dir(job_id) / "global" / "ansible" / "inventory.yml"
            shared = self.base_git_dir / "inventory_state" / "global" / "ansible" / "inventory.yml"
            with open(snapshot if snapshot.exists() else shared, "r", encoding="utf-8") as handle:
                data = yaml.safe_load(handle) or {}
        except Exception:
            return 0
        redactor = self._redactor(job_id)
        redactor.add_many(secret_values_of(data))
        return len(redactor)

    def _log_line(self, job_id, text: str) -> None:
        """Append one line to the job log: the host file (as before) and the database.
        Secret values are masked first — nothing unredacted is stored or streamed."""
        text = self._redact(job_id, text)
        try:
            with open(self.config.get_log_path(job_id), "a", encoding="utf-8") as f:
                f.write(text + "\n")
        except Exception:
            pass
        writer = self._log_writer(job_id)
        if writer is not None:
            writer.append(text)

    def _sync_runners(self, job_id, force: bool = False) -> None:
        """Publish this job's runner/task state (status + last 50 log lines per
        task) to the database — throttled to one write per second per job unless
        ``force``. The SSE stream of every instance composes ``active_tasks`` from it."""
        if self.queue is None or job_id in (None, -1, 0):
            return
        now = time.monotonic()
        if not force and now - self._runners_last_push.get(job_id, 0.0) < 1.0:
            return
        self._runners_last_push[job_id] = now
        snapshot = {
            name: {"status": data.get("status"), "logs": list(data.get("logs") or [])[-50:], "job_id": job_id}
            for name, data in (self.state.get("active_tasks") or {}).items()
            if isinstance(data, dict) and data.get("job_id") == job_id
        }
        try:
            # One write in flight per job, the newest snapshot wins: a task per
            # second per job piled up threads (and pooled connections) for as
            # long as the database did not answer.
            self._runner_snapshots.push(job_id, snapshot)
        except Exception as exc:
            log.debug("Runner snapshot not scheduled: %s", exc)

    async def _publish_snapshots(self) -> None:
        """Store the disk-derived read models (catalog, assignments, terraform hosts,
        generated inventory) in the database so instances without the git working
        trees can serve them. Runs on the executing instance after every pipeline."""
        try:
            from . import api as _api

            await off_loop(_api.publish_repo_snapshots)
        except Exception as exc:
            log.debug("Repo snapshot publish skipped: %s", exc)

    async def _run_repo_sync_job(self, job_id: int) -> None:
        """``repo_sync`` job: pull the core repositories and refresh the snapshots."""
        self.state["running_jobs"] = self.state.get("running_jobs", 0) + 1
        self.state["is_running"] = True
        final_status = "FAILED"
        writer = self._log_writer(job_id)
        # Same per-job log capture as run_pipeline, so the git sync output lands in the job log.
        _job_ctx_token = _job_id_ctxvar.set(job_id)
        await self._prime_redactor(job_id)
        bridge = JobFileLogBridge(self.config.get_log_path(job_id), job_id=job_id,
                                  sink=writer.append if writer else None,
                                  redact=lambda line, _jid=job_id: self._redact(_jid, line))
        logging.getLogger("IaC:Engine").addHandler(bridge)
        try:
            self.push_progress(job_id, progress=10, current_step="Syncing core repositories")
            log.info("[SYSTEM] Repository sync started.")
            ok = await self.sync_core_repos()
            self.push_progress(job_id, progress=80, current_step="Publishing snapshots")
            await self._publish_snapshots()
            final_status = "SUCCESS" if ok else "FAILED"
            self.push_progress(job_id, progress=100 if ok else None,
                               current_step="Repositories synced" if ok else "Sync completed with failures")
            log.info(f"[SYSTEM] Repository sync finished: {final_status}.")
        except asyncio.CancelledError:
            # ABORTED only on an operator's abort; otherwise the row stays RUNNING
            # and the next runner start closes it ("System Restart").
            requested = job_id in self.__dict__.setdefault("_abort_requested", set())
            final_status = self._stop_verdict(job_id)[0] if requested else None
            raise
        except Exception as exc:
            log.error(f"Repository sync job #{job_id} failed: {exc}")
            self.push_progress(job_id, progress=None, current_step=f"Failed: {exc}"[:250])
        finally:
            logging.getLogger("IaC:Engine").removeHandler(bridge)
            _job_id_ctxvar.reset(_job_ctx_token)
            self.state["running_jobs"] = max(0, self.state.get("running_jobs", 0) - 1)
            self.state["is_running"] = self.state["running_jobs"] > 0
            if final_status:
                await off_loop(self.close_job_row, job_id, final_status, end_override=False)
            self.__dict__.setdefault("_abort_requested", set()).discard(job_id)
            self.__dict__.setdefault("_stop_reasons", {}).pop(job_id, None)
            await self._close_log_writer(job_id)

    def request_abort(self, job_id: int, *, status: str = "ABORTED", reason: str | None = None) -> None:
        """Mark ``job_id`` as stopped on request: its cancellation is terminal, not
        a detach. An operator's abort ends as ABORTED; the sweep's stop for the
        maximum runtime (review C4) passes ``status="FAILED"`` and its reason."""
        self.__dict__.setdefault("_abort_requested", set()).add(int(job_id))
        if status == "FAILED":
            self.__dict__.setdefault("_stop_reasons", {})[int(job_id)] = ("FAILED", str(reason or "")[:250])

    def _stop_verdict(self, job_id: int) -> tuple[str, str | None]:
        """``(final status, reason)`` of a requested stop — ABORTED unless the
        request said otherwise."""
        status, reason = self.__dict__.setdefault("_stop_reasons", {}).get(int(job_id), ("ABORTED", None))
        return status, (reason or None)

    def _mark_stage(self, job_id, index: int, total: int, stage, progress, step: str) -> None:
        """Progress write of a stage start that also records WHERE the job is, in
        the row (``exec_state``): restart recovery decides from it whether the
        pipeline had reached its last stage."""
        name = str(getattr(stage, "name", "") or stage.__class__.__name__)
        self.__dict__.setdefault("_job_stage", {})[job_id] = (index + 1, total, name)
        self.push_progress(job_id, progress=progress, current_step=step, exec_state={
            "stage": index + 1, "stages": total, "stage_name": name, "last": index + 1 >= total,
        })

    def register_recovered(self, job_id: int, containers: list[dict]) -> None:
        """Make re-attached containers visible (UI, heartbeat) before their
        watchers start."""
        tasks = self.state.setdefault("active_tasks", {})
        for container in containers:
            tasks[container["task_name"]] = {
                "status": "running_terraform" if container["kind"] == "terraform" else "running_ansible",
                "logs": [], "job_id": job_id,
            }
        self._sync_runners(job_id, force=True)

    async def recover_job(self, job_id: int, containers: list[dict]) -> str | None:
        """Close a job a previous incarnation of this runner left behind, from ALL
        its containers (audit OC-10) — running ones are followed to their end,
        finished ones are read; output that is already in the job log is not
        stored twice.

        * a container failed                       → FAILED
        * services of a bulk rollout never started → FAILED "Interrupted …" (OC-07)
        * the pipeline was not in its last stage   → FAILED "Interrupted … at stage
          i/n": the remaining stages (service deploy, rules, state persist) did
          not run — a green container is not a green pipeline
        * last stage and every container exit 0    → SUCCESS
        * rows without stage info (older plugin)   → exit codes decide, as before

        Returns the final status, ``None`` when the row was closed elsewhere
        meanwhile (its state stands). A cancellation (another reload) leaves the
        row RUNNING for the next incarnation.
        """
        self.state["running_jobs"] = self.state.get("running_jobs", 0) + 1
        self.state["is_running"] = True
        try:
            # The rest of the containers' output is masked like the first part was.
            await self._prime_redactor(job_id)
            await off_loop(self._register_inventory_secrets, job_id)
            watchers = []
            for container in containers:
                stored = 0
                if getattr(self, "queue", None) is not None:
                    stored = await off_loop(self.queue.count_task_lines, job_id, container["task_name"])
                watchers.append(self._watch_detached_runner(
                    container["name"], container["task_name"], job_id,
                    kind=container["kind"], skip_lines=stored))
            results = await asyncio.gather(*watchers, return_exceptions=True)
            all_ok = all(isinstance(r, tuple) and bool(r[0]) for r in results)
            # "Ended" needs an exit code: a watcher that lost track of its container
            # does not know whether it still runs.
            all_ended = all(isinstance(r, tuple) and isinstance(r[1], dict) and r[1].get("exit_code") is not None
                            for r in results)

            interrupted = await self.interrupted_reason(job_id)
            try:
                exec_state = await off_loop(self.db.get_exec_state, job_id)
            except Exception:
                exec_state = {"stage": "?", "stages": "?", "stage_name": "unknown", "last": False}
            if interrupted:
                final, step = "FAILED", interrupted
            elif not all_ok:
                final, step = "FAILED", "Recovered after runner restart (failed)"
            elif isinstance(exec_state, dict) and not exec_state.get("last"):
                final = "FAILED"
                step = (f"Interrupted by a runner restart at stage {exec_state.get('stage')}/{exec_state.get('stages')} "
                        f"({exec_state.get('stage_name')}) — the remaining stages did not run; re-trigger the pipeline")
            else:
                final, step = "SUCCESS", "Recovered after runner restart"
            self._log_line(job_id, f"[SYSTEM] {step}.")

            def _close() -> bool:
                # One thread call: a cancellation of this task (another reload)
                # cannot land between "job closed" and "override ended".
                done = self.close_job_row(job_id, final, step=step[:250],
                                          progress=100 if final == "SUCCESS" else None, end_override=False)
                if all_ended and getattr(self, "queue", None) is not None:
                    # Every container was followed to its exit: locks the detached
                    # pipeline kept are free now, not after the takeover grace.
                    self.queue.release_job_locks(job_id)
                getattr(self.db, "claims", {}).pop(job_id, None)
                self.end_override_for(job_id)
                return done

            closed = await off_loop(_close)
            await self._close_log_writer(job_id)
            self._cleanup_inventory_snapshot(job_id)
            self.__dict__.setdefault("_redactors", {}).pop(job_id, None)
            if not closed:
                log.warning(f"RECOVERY: job #{job_id} was closed elsewhere meanwhile — its state stands "
                            f"(containers: {'ok' if all_ok else 'failed'}).")
                return None
            self.state["last_deployment"] = final
            self._notify(f"Pipeline #{job_id}", f"{step}.", "positive" if final == "SUCCESS" else "negative",
                         notification_id=f"job_{job_id}")
            log.info(f"RECOVERY: job #{job_id} closed as {final} from {len(containers)} container(s).")
            return final
        finally:
            self.state["running_jobs"] = max(0, self.state.get("running_jobs", 0) - 1)
            self.state["is_running"] = self.state["running_jobs"] > 0

    async def flush_for_shutdown(self, timeout: float = 3.0) -> None:
        """Persist what is still buffered (job-log writers, runner snapshots)
        before the plugin goes away. Bounded; never raises."""
        deadline = time.monotonic() + max(0.2, timeout)
        for job_id in list(self._log_writers):
            self._sync_runners(job_id, force=True)
            try:
                await asyncio.wait_for(self._close_log_writer(job_id), timeout=max(0.2, deadline - time.monotonic()))
            except Exception as exc:
                log.debug(f"shutdown flush for job #{job_id} incomplete: {exc}")
        # The steps the detached jobs just recorded ("detached at stage i/n") and
        # the last runner snapshots: the next incarnation and the UI read them.
        for writer in (self._progress, self._runner_snapshots):
            for job_id in writer.keys():
                if not await writer.flush(job_id, timeout=max(0.2, deadline - time.monotonic())):
                    log.debug(f"shutdown flush for job #{job_id} incomplete (database slow).")

    #: ``active_tasks`` statuses that mean "a container of this task may be running".
    _LIVE_TASK_STATUSES = ("pulling_image", "running_ansible", "running_terraform")

    def attended_job_ids(self) -> set[int]:
        """Jobs this process still watches containers for (incl. re-attached ones
        that are not worker tasks) — they are heartbeated like running job tasks."""
        return {
            int(data["job_id"]) for data in (self.state.get("active_tasks") or {}).values()
            if isinstance(data, dict) and data.get("job_id") and data.get("status") in self._LIVE_TASK_STATUSES
        }

    # -- what a runner container may write (audit OS-06 A) -----------------------------
    #: Where a job's scratch directory appears inside its Ansible containers.
    SCRATCH_MOUNT = "/data/scratch"

    def _git_dirs_to_mask(self) -> list[str]:
        """Container paths of every ``.git`` directory below the two mounted
        trees (core repositories and service checkouts). Sync (directory scan)."""
        masks = []
        for root, mount in ((self.base_git_dir, "/data/storage/git_repos"),
                            (self.config.services_dir, "/data/storage/services")):
            try:
                for git_dir in sorted(Path(root).glob("*/.git")):
                    if git_dir.is_dir():
                        masks.append(f"{mount}/{git_dir.parent.name}/.git")
            except OSError as exc:
                log.warning(f"[Runner] could not list the checkouts below {root}: {exc}")
        return masks

    def _ansible_mounts(self, job_id, h_git: str, h_svc: str, readonly: bool) -> list[str]:
        """``docker run`` mount options of an Ansible runner. Sync (directory
        scan, mkdir): call through ``off_loop``.

        Read-only mode (setting ``runner_readonly_mounts``, default on):

        * ``git_repos`` and ``services`` are mounted READ-ONLY. The container
          reads playbooks, roles, the inventory snapshot, the service checkout
          and its SSH key file from them; it builds in its own filesystem
          (``/tmp/aac_builds``) and deploys over SSH. It used to have both trees
          read-write: a playbook, a role or a service repository could rewrite
          another repository, the generated inventory — or plant
          ``.git/hooks``/``.git/config`` that git on the core side runs later.
        * every ``.git`` below them is hidden behind an empty read-only tmpfs —
          history, remotes and credentials old clones kept in ``.git/config``
          are none of the playbook's business;
        * a per-job scratch directory is mounted read-write at
          ``/data/scratch`` (``IAC_SCRATCH_DIR``) for anything a playbook wants
          to keep between its containers; it is removed with the job's
          inventory snapshot.
        """
        if not readonly:
            return ["-v", f"{h_git}:/data/storage/git_repos", "-v", f"{h_svc}:/data/storage/services"]
        args = ["-v", f"{h_git}:/data/storage/git_repos:ro", "-v", f"{h_svc}:/data/storage/services:ro"]
        for path in self._git_dirs_to_mask():
            args += ["--tmpfs", f"{path}:ro,size=64k,mode=0555"]
        if job_id and job_id > 0:
            scratch_rel = f".job_snapshots/job_{job_id}/scratch"
            try:
                (self.base_git_dir / scratch_rel).mkdir(parents=True, exist_ok=True)
                args += ["-v", f"{h_git}/{scratch_rel}:{self.SCRATCH_MOUNT}:rw",
                         "-e", f"IAC_SCRATCH_DIR={self.SCRATCH_MOUNT}"]
            except OSError as exc:
                log.warning(f"[Runner] no scratch directory for job #{job_id}: {exc}")
        return args

    def _terraform_mounts(self, h_git: str, run_rel_dir: str, readonly: bool) -> list[str]:
        """``docker run`` mount options of a Terraform runner.

        Read-only mode: tofu gets ITS run directory read-write — the rendered
        environment with its modules, ``.terraform``, the lock file, the plan
        file — and nothing else of ``git_repos`` (it had all of it read-write,
        ``.git`` directories included). The provider cache is mounted read-only:
        a run cannot replace a provider binary that later runs execute with the
        hypervisor credentials. See the ``init`` fallback in
        ``execute_terraform_docker`` for a cache that lacks a provider.
        """
        providers = getattr(self.config, "host_terraform_providers_dir", None)
        if not readonly:
            args = ["-v", f"{h_git}:/data/storage/git_repos:rw"]
            if providers:
                args += ["-v", f"{providers}:/data/storage/terraform-providers:rw"]
            return args
        args = ["-v", f"{h_git}/{run_rel_dir}:/data/storage/git_repos/{run_rel_dir}:rw"]
        if providers:
            args += ["-v", f"{providers}:/data/storage/terraform-providers:ro"]
        return args

    #: Seconds a Terraform container gets to finish its current state write on abort.
    _TF_STOP_GRACE_SECONDS = 30

    #: Seconds one ``docker ps`` / ``docker rm`` may take before it counts as failed.
    _DOCKER_QUERY_TIMEOUT_SECONDS = 20.0

    async def _docker(self, *args: str, timeout: float | None = None) -> tuple[int, bytes, bytes]:
        """Run ``docker <args>`` off the event loop: ``(returncode, stdout, stderr)``.
        A call that does not answer in time is killed and raises
        :class:`ContainerStateUnknown` — a hanging daemon is not an answer."""
        proc = await asyncio.create_subprocess_exec(
            "docker", *args, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        try:
            out, err = await asyncio.wait_for(proc.communicate(), timeout=timeout)
        except asyncio.TimeoutError:
            with contextlib.suppress(Exception):
                proc.kill()
            raise ContainerStateUnknown(f"'docker {args[0]}' did not answer within {int(timeout or 0)}s") from None
        return int(proc.returncode or 0), out or b"", err or b""

    async def _list_job_containers(self, job_id: int | None = None) -> list[dict]:
        """Runner containers on this host by label (all states): ``[{id, name,
        state, job_id, task_name, kind}]``. Both kinds — Ansible and Terraform —
        carry ``iac_job_id``; ``kind`` falls back to the name prefix for
        containers started by an older plugin version.

        ``[]`` means "Docker answered: there are none". A listing that failed or
        timed out raises :class:`ContainerStateUnknown` (review C1): it used to
        look like "no containers", which closed jobs whose tofu/ansible container
        was still running and made their state lock takeable.
        """
        if not shutil.which("docker"):
            # No docker CLI on this instance: it cannot have started a runner
            # container either (control-plane pods) — that IS an answer.
            return []
        label = f"label=iac_job_id={job_id}" if job_id is not None else "label=iac_job_id"
        fmt = ('{{.ID}}\t{{.Names}}\t{{.State}}\t{{.Label "iac_job_id"}}\t'
               '{{.Label "iac_task_name"}}\t{{.Label "iac_kind"}}')
        code, out, err = await self._docker("ps", "-a", "--filter", label, "--format", fmt,
                                            timeout=self._DOCKER_QUERY_TIMEOUT_SECONDS)
        if code != 0:
            detail = err.decode(errors="replace").strip().splitlines()
            raise ContainerStateUnknown(
                f"'docker ps' failed with exit code {code}: {(detail[-1] if detail else 'no error output')[:200]}")
        containers = []
        for line in out.decode(errors="replace").splitlines():
            parts = line.split("\t")
            if len(parts) < 4 or not parts[0].strip():
                continue
            name = parts[1]
            kind = (parts[5].strip() if len(parts) > 5 else "") or ("terraform" if name.startswith("iac-tf-") else "ansible")
            task = (parts[4].strip() if len(parts) > 4 else "") or name.replace("aac-runner-", "")
            try:
                cid_job = int(parts[3])
            except ValueError:
                continue
            containers.append({"id": parts[0].strip(), "name": name, "state": parts[2].strip(),
                               "job_id": cid_job, "task_name": task, "kind": kind})
        return containers

    async def stop_job_containers(self, job_id: int) -> int:
        """Stop and remove this host's runner containers of ``job_id`` (found by
        label — Terraform containers too, audit OC-02). A running Terraform
        container is stopped with a grace period first so tofu can finish writing
        its state; everything is removed afterwards. No status write — callers
        decide what the job's row becomes. Returns the number of containers.

        Raises :class:`ContainerStateUnknown` when Docker did not answer the
        listing or did not remove the containers (review C1): "could not look"
        must never read as "nothing to stop" — the caller retries and reports.
        """
        containers = await self._list_job_containers(job_id)
        tf_running = [c["id"] for c in containers if c["kind"] == "terraform" and c["state"] == "running"]
        if tf_running:
            # Its result does not matter: the forced removal below is what counts.
            with contextlib.suppress(ContainerStateUnknown):
                await self._docker("stop", "-t", str(self._TF_STOP_GRACE_SECONDS), *tf_running,
                                   timeout=self._TF_STOP_GRACE_SECONDS + self._DOCKER_QUERY_TIMEOUT_SECONDS)
        ids = [c["id"] for c in containers]
        if ids:
            code, _out, err = await self._docker("rm", "-f", *ids, timeout=self._DOCKER_QUERY_TIMEOUT_SECONDS)
            detail = err.decode(errors="replace").strip().splitlines()
            if code != 0 and not self._only_gone_or_going(detail):
                raise ContainerStateUnknown(
                    f"'docker rm' for job #{job_id} failed with exit code {code}: "
                    f"{(detail[-1] if detail else 'no error output')[:200]}")
        for data in list((self.state.get("active_tasks") or {}).values()):
            if isinstance(data, dict) and data.get("job_id") == job_id:
                data["status"] = "aborted"
        return len(ids)

    #: ``docker rm`` errors that mean "this container is (being) removed already".
    _RM_GONE_MARKERS = ("is already in progress", "No such container")

    @classmethod
    def _only_gone_or_going(cls, error_lines: list[str]) -> bool:
        """True when every error line of a failed ``docker rm`` only says that a
        container is gone or being removed by someone else — two stop paths of the
        same job (abort relay and worker fencing, staging 2026-11-15 job #27) race
        for the same container; the loser is not "could not be stopped"."""
        lines = [line for line in error_lines if line.strip()]
        return bool(lines) and all(any(m in line for m in cls._RM_GONE_MARKERS) for line in lines)

    async def abort_job(self, job_id: int, *, reason: str = "Aborted by User", status: str = "ABORTED") -> int:
        """Kill this host's runner containers of ``job_id`` and close its row as
        ``status`` (ABORTED; FAILED for a stop by the runtime limit) — a no-op
        when the row is no longer RUNNING/ours. Returns the number of
        containers removed. Raises :class:`ContainerStateUnknown` — before any
        row write — when the containers could not be stopped."""
        killed = await self.stop_job_containers(job_id)
        self._sync_runners(job_id, force=True)

        await off_loop(self.close_job_row, job_id, "FAILED" if status == "FAILED" else "ABORTED", step=reason)
        return killed

    async def _on_git_status(self, payload: dict):
        request_id = payload.get("request_id")
        if request_id:
            pending = self.pending_syncs.get(request_id)
            if pending:
                _, fut = pending
                if not fut.done():
                    fut.set_result(payload)
            self.pending_syncs.pop(request_id, None)
            return

        # Ignore legacy status events without request_id to prevent ambiguous correlation
        # when multiple git handlers emit updates for the same repo.
        status = payload.get("status")
        repo_id = payload.get("repo_id")
        if repo_id and status:
            log.debug(
                f"Ignoring uncorrelated git status for repo '{repo_id}' without request_id: {status}"
            )

    def _repo_credentials(self, role_slug: str) -> tuple[dict | None, str | None]:
        """``(repo config, credential)`` of a core repo — two Vault round trips.
        Synchronous: call through ``off_loop``. ``(None, None)`` when the repo
        is not configured; raises on an unreadable configuration."""
        raw_config = self.ctx.get_secret(f"repo_{role_slug}_config")
        if not raw_config:
            return None, None
        config = json.loads(raw_config)
        if not isinstance(config, dict) or not config.get("url"):
            return (config if isinstance(config, dict) else {}), None
        # A reference can only resolve to a credential alias — never to
        # another secret of the plugin (settings_schema.resolve_credential).
        return config, resolve_credential(self.ctx, config.get("token_key"))

    async def execute_git_sync(self, role_slug: str) -> bool:
        """Sync a core repo; transient network errors are retried with backoff."""
        from . import git_retry

        config, secret_value = await off_loop(self._repo_credentials, role_slug)
        if config is None: return False
        if not config.get("url"): return True

        attempts, base, cap = git_retry.retry_settings()
        for attempt in range(1, attempts + 1):
            ok, error = await self._git_sync_once(role_slug, config, secret_value)
            if ok:
                if attempt > 1:
                    log.info(f"Git sync of '{role_slug}' succeeded on attempt {attempt}/{attempts}.")
                return True
            # A timeout (error is None) already waited 240 s — not retried.
            if error is None or not git_retry.is_transient_git_error(error):
                return False
            if attempt >= attempts:
                log.error(f"Git sync of '{role_slug}' still failing after {attempts} attempts: {error}")
                return False
            delay = git_retry.backoff_delay(attempt, base, cap)
            log.warning(f"Git sync of '{role_slug}' failed transiently: {error} - "
                        f"retry {attempt + 1}/{attempts} in {delay:.0f}s ...")
            await asyncio.sleep(delay)
        return False

    async def _git_sync_once(self, role_slug: str, config: dict, secret_value) -> tuple[bool, str | None]:
        """One sync request. ``(ok, error)``; ``error`` is None on timeout."""
        request_id = f"sync:{role_slug}:{uuid.uuid4().hex[:12]}"
        future = asyncio.get_event_loop().create_future()
        self.pending_syncs[request_id] = (role_slug, future)

        self.ctx.emit("git:sync", {
            "request_id": request_id,
            "repo_id": role_slug,
            "url": config.get("url"),
            "auth_type": "ssh" if "git@" in config.get("url") else "token",
            "secret_value": secret_value or ""
        })
        try:
            result = await asyncio.wait_for(future, timeout=240.0)
        except asyncio.TimeoutError:
            log.error(f"Git sync of '{role_slug}' timed out after 240s (no answer from the core git service).")
            return False, None
        finally:
            self.pending_syncs.pop(request_id, None)
        if result.get("status") == "synced":
            return True, ""
        # The core's reason (DNS failure, 401 after a token rotation, …) belongs in
        # the job log — "Failed to sync iac_controller" alone sent operators to the
        # runner's container log during the 2026-10-28 outage (audit OC-16).
        error = result.get('error') or result.get('status') or 'unknown error'
        log.error(f"Git sync of '{role_slug}' failed: {error}")
        return False, str(error)

    def repo_token(self, role_slug: str) -> str | None:
        """Access token for a configured core repo (``repo_<slug>_config.token_key``)."""
        raw = self.ctx.get_secret(f"repo_{role_slug}_config")
        if not raw:
            return None
        try:
            key = (json.loads(raw) or {}).get("token_key")
        except Exception:
            return None
        return resolve_credential(self.ctx, key)

    async def repo_head_sha(self, role_slug: str) -> str:
        """HEAD commit of a synced core repo working tree ('' when unknown)."""
        from .state_publisher import head_sha
        repo = self.base_git_dir / role_slug
        return await head_sha(repo) if (repo / ".git").exists() else ""

    async def execute_git_commit_push(self, role_slug: str, message: str) -> str:
        request_id = f"commit:{role_slug}:{uuid.uuid4().hex[:12]}"
        future = asyncio.get_event_loop().create_future()
        self.pending_syncs[request_id] = (role_slug, future)

        auth_type = "none"
        secret_value = None
        try:
            cfg, credential = await off_loop(self._repo_credentials, role_slug)
            if cfg and cfg.get("token_key"):
                secret_value = credential
                auth_type = "ssh" if str(cfg.get("url") or "").startswith("git@") else "token"
        except Exception:
            pass

        self.ctx.emit("git:commit_push", {
            "request_id": request_id,
            "repo_id": role_slug,
            "message": message,
            "is_local": False,
            "auth_type": auth_type,
            "secret_value": secret_value,
        })
        try: return (await asyncio.wait_for(future, timeout=240.0)).get("status", "failed")
        except asyncio.TimeoutError: return "timeout"
        finally:
            self.pending_syncs.pop(request_id, None)

    async def _execute_native_generation(self):
        # Traverse up 3 levels: engine.py → controller/ → app/ → plugin_root/
        plugin_root = Path(__file__).parent.parent.parent.resolve()
        generator_script = plugin_root / "iac_core" / "app" / "generator.py"
        generator_root = plugin_root / "iac_core" / "app"
        vendor_dir = plugin_root / "vendor"
        # The main Lyndrix application root (e.g., /app in Docker)
        app_root = plugin_root.parents[1]
        
        if not generator_script.exists():
            raise FileNotFoundError(f"Generator script not found at {generator_script}")

        # The generator renders Jinja from the iac-controller: it gets an explicit,
        # minimal environment (audit OS-06) — not the core's, with its database
        # password, session secret and Vault material — plus the PYTHONPATH below.
        env = generator_env()
        
        # Build a new PYTHONPATH, prioritizing the plugin's vendored libraries
        # and its own source root for relative imports.
        new_path_parts = []
        if vendor_dir.exists():
            new_path_parts.append(str(vendor_dir))
        if generator_root.exists():
            new_path_parts.append(str(generator_root))
        if app_root.exists():
            new_path_parts.append(str(app_root))
        if env.get("PYTHONPATH"):
            new_path_parts.append(env["PYTHONPATH"])
        env["PYTHONPATH"] = ":".join(new_path_parts)

        cmd = [
            sys.executable, str(generator_script),
            "--inventory-dir", str(self.base_git_dir / "iac_controller"),
            "--output-dir", str(self.base_git_dir / "inventory_state")
        ]
        
        proc = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT, env=env)
        stdout, _ = await proc.communicate()
        
        if proc.returncode != 0:
            raise RuntimeError(f"Native artifact generation failed:\n{stdout.decode('utf-8', errors='replace')}")

    def _job_inventory_snapshot_dir(self, job_id: int) -> Path:
        """Per-job immutable copy of the generated inventory. Lives under the shared
        git_repos dir so the ansible runner's existing bind mount already exposes it
        inside the container."""
        return self.base_git_dir / ".job_snapshots" / f"job_{job_id}" / "inventory_state"

    async def _generate_inventory_and_snapshot(self, job_id: int):
        """Regenerate the shared inventory under a global lock, then pin an immutable
        per-job snapshot to deploy from.

        Fixes the concurrency race where two pipelines ran at once: pipeline B's
        generation rewrote ``inventory_state`` while pipeline A was mid-deploy reading
        it, so A fell back to the publishable ``CHANGE_ME``/``example.com`` defaults and
        came up mis-configured. The lock serializes generation so runs never corrupt
        each other's output; the snapshot then isolates A's deploy from any later
        regeneration by B.
        """
        async with self._shared_state_lock:
            await self._execute_native_generation()
            if job_id:
                # copytree of the generated tree (still under the lock: nobody
                # regenerates while it is copied).
                await off_loop(self._snapshot_inventory, job_id)
        if job_id:
            # What this job will render into env files must never show up in its log.
            await off_loop(self._register_inventory_secrets, job_id)

    def _snapshot_inventory(self, job_id: int):
        src = self.base_git_dir / "inventory_state"
        dst = self._job_inventory_snapshot_dir(job_id)
        if dst.exists():
            shutil.rmtree(dst, ignore_errors=True)
        dst.parent.mkdir(parents=True, exist_ok=True)
        # Snapshot only the rendered inventory the deploy reads. Exclude .git and the
        # terraform working dirs (.terraform_runs/.terraform): they hold ~100MB of state
        # plus provider symlinks into the shared baked mirror (/data/storage/terraform-
        # providers/...) that copytree would try to dereference and fail on. symlinks=True
        # copies any remaining links verbatim instead of following dangling targets.
        shutil.copytree(
            src, dst,
            ignore=shutil.ignore_patterns(".git", ".terraform_runs", ".terraform"),
            symlinks=True,
            ignore_dangling_symlinks=True,
        )
        self._assert_no_placeholder_leak(dst)

    def _assert_no_placeholder_leak(self, inventory_dir: Path):
        """Seatbelt (independent of the snapshot): refuse to deploy an inventory that
        still carries the publishable ``CHANGE_ME`` placeholder — it is only ever
        present when generation read partial source state. Fail loudly instead of
        bringing a service up broken."""
        inv_file = inventory_dir / "global" / "ansible" / "inventory.yml"
        try:
            text = inv_file.read_text(errors="replace") if inv_file.exists() else ""
        except Exception:
            return
        if "CHANGE_ME" in text:
            raise RuntimeError(
                "Seatbelt: generated inventory still contains CHANGE_ME placeholders — "
                "refusing to deploy stale/partial state. Re-run once repo syncs settle."
            )

    def _cleanup_inventory_snapshot(self, job_id: int):
        try:
            snap_root = self.base_git_dir / ".job_snapshots" / f"job_{job_id}"
            if snap_root.exists():
                shutil.rmtree(snap_root, ignore_errors=True)
        except Exception:
            pass

    # Extracts the tfvars key (== hostname) from a container resource address like
    # ``module.lxc_cerberus.proxmox_virtual_environment_container.ct["docker-dev"]``.
    _TF_CT_HOST_RE = re.compile(r'proxmox_virtual_environment_container\.ct\["([^"]+)"\]')

    async def _watch_detached_runner(self, container_name: str, task_name: str, job_id: int, *,
                                     kind: str | None = None, tolerate_already_running: bool = False,
                                     tf_host: str | None = None, skip_lines: int = 0):
        """Follow a runner container to its end and return ``(success, stats)``.

        Success is the container's exit code, cross-checked with Ansible's recap —
        never a phrase somewhere in the output (audit OS-14, see runner_output).
        ``kind`` is ``ansible`` or ``terraform`` (derived from the container name
        when a recovery path does not know it); ``tolerate_already_running`` is
        set only by a Terraform run that really applies. ``skip_lines``: output
        lines that are already in the job log (re-attach after a restart) — they
        are parsed for the verdict but not stored again.
        """
        if kind is None:
            kind = "terraform" if container_name.startswith("iac-tf-") else "ansible"
        parser = RunnerOutputParser(kind, tolerate_already_running=tolerate_already_running, tf_host=tf_host)
        ansible_progress = 50.0  # Base progress for Ansible phase

        try:
            log_proc = await asyncio.create_subprocess_exec("docker", "logs", "-f", container_name, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT)
            while True:
                line = await log_proc.stdout.readline()
                if not line: break
                decoded = line.decode('utf-8', errors='replace').rstrip()
                if decoded:
                    parser.feed(decoded)
                    if skip_lines > 0:
                        skip_lines -= 1      # stored before the restart — not again
                        continue
                    # 1. WRITE TO DISK + DATABASE (file for the host, DB for every instance)
                    self._log_line(job_id, f"[{task_name}] {decoded}")

                    # 2. MICRO-PROGRESS SNIFFER
                    if "TASK [" in decoded:
                        ansible_task = decoded.split("TASK [")[1].split("]")[0]
                        ansible_progress = min(99.0, ansible_progress + 1.5)  # Increment slightly per task, capping at 99%
                        # Coalesced and off the loop: a playbook prints these faster
                        # than a slow database answers (audit OC-08 B2).
                        self.push_progress(job_id, progress=int(ansible_progress), current_step=f"Ansible: {ansible_task}")

                    # 3. LIGHTWEIGHT UI MEMORY (Keep only the last 50 lines for the active popup)
                    if "active_tasks" in self.state and task_name in self.state["active_tasks"]:
                        self.state["active_tasks"][task_name]["logs"].append(self._redact(job_id, decoded))
                        if len(self.state["active_tasks"][task_name]["logs"]) > 50:
                            self.state["active_tasks"][task_name]["logs"].pop(0)
                        self._sync_runners(job_id)  # throttled DB snapshot for the other instances

            wait_proc = await asyncio.create_subprocess_exec(
                "docker", "wait", container_name,
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            )
            stdout, stderr = await wait_proc.communicate()
            wait_out = stdout.decode("utf-8", errors="replace").strip()
            try:
                exit_code: int | None = int(wait_out)
            except ValueError:
                # Container already gone (auto-removed / killed) — the exit code is
                # lost. Say so in the job log instead of failing silently.
                exit_code = None
                wait_err = stderr.decode("utf-8", errors="replace").strip() or wait_out or "no output"
                msg = (f"[ERROR] could not read the runner exit code ({wait_err}); "
                       "the output above may be incomplete.")
                log.error("[Runner] %s: %s", task_name, msg)
                self._log_line(job_id, f"[SYSTEM] [{task_name}] {msg}")
            success, note = parser.verdict(exit_code)
            if note:
                level = "WARNING" if success else "ERROR"
                log.warning("[Runner] %s: %s", task_name, note)
                self._log_line(job_id, f"[SYSTEM] [{task_name}] [{level}] {note}.")
            if not success and exit_code is not None:
                self._log_line(job_id, f"[SYSTEM] [{task_name}] [ERROR] runner container exited with code {exit_code}.")

            if "active_tasks" in self.state and task_name in self.state["active_tasks"]:
                self.state["active_tasks"][task_name]["status"] = "success" if success else "failed"
                self._sync_runners(job_id, force=True)
            await asyncio.create_subprocess_exec("docker", "rm", "-f", container_name)
            return success, parser.stats(exit_code)

        except Exception as exc:  # noqa: BLE001
            log.exception("[Runner] watching '%s' (%s) failed", task_name, container_name)
            self._log_line(job_id, f"[SYSTEM] [{task_name}] [ERROR] lost track of runner container '{container_name}': {exc!r}")
            if "active_tasks" in self.state and task_name in self.state["active_tasks"]:
                self.state["active_tasks"][task_name]["status"] = "error"
                self._sync_runners(job_id, force=True)
            return False, {"successful_hosts": 0, "failed_hosts": 0, "exit_code": None}

    def _resolve_host_ip(self, host_name: str) -> str | None:
        """Best-effort lookup of a host's ansible_host (IP) from generated inventory."""
        inv_path = self.base_git_dir / "inventory_state" / "global" / "ansible" / "inventory.yml"
        try:
            with open(inv_path, "r", encoding="utf-8") as fh:
                data = yaml.safe_load(fh) or {}
        except Exception:
            return None
        hosts = ((data.get("all") or {}).get("hosts") or {})
        host_vars = hosts.get(host_name)
        if isinstance(host_vars, dict):
            ip = host_vars.get("ansible_host")
            return str(ip).strip() if ip else None
        return None

    async def _await_host_ssh(self, host_name: str, timeout: float = 120.0):
        """Poll TCP/22 on the host until reachable so a freshly-booted guest is
        ready before the bootstrap playbook connects. Non-fatal on timeout."""
        ip = await off_loop(self._resolve_host_ip, host_name)   # parses the generated inventory
        if not ip:
            log.info(f"No ansible_host for '{host_name}'; skipping SSH readiness wait.")
            return
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                reader, writer = await asyncio.wait_for(asyncio.open_connection(ip, 22), timeout=5)
                writer.close()
                try:
                    await writer.wait_closed()
                except Exception:
                    pass
                log.info(f"Host '{host_name}' ({ip}:22) is reachable; proceeding with bootstrap.")
                return
            except Exception:
                await asyncio.sleep(5)
        log.warning(f"Timed out waiting for SSH on '{host_name}' ({ip}:22); proceeding anyway.")

    def _find_terraform_context_for_host(self, host_name: str) -> dict:
        inventory_root = self.base_git_dir / "inventory_state"
        matches: list[dict] = []
        for tfvars_path in inventory_root.rglob("terraform/terraform.tfvars.json"):
            try:
                with open(tfvars_path, "r", encoding="utf-8") as fh:
                    data = json.load(fh) or {}
            except Exception:
                continue
            containers = data.get("containers") or {}
            host_cfg = containers.get(host_name)
            if not isinstance(host_cfg, dict):
                continue

            rel = tfvars_path.relative_to(inventory_root)
            parts = rel.parts
            if len(parts) < 4:
                continue
            site, stage = parts[0], parts[1]
            env_name = f"{site}_{stage}"
            node_name = str(host_cfg.get("node_name") or "").strip()
            if not node_name:
                continue
            matches.append(
                {
                    "tfvars_path": tfvars_path,
                    "site": site,
                    "stage": stage,
                    "env_name": env_name,
                    "node_name": node_name,
                }
            )

        if not matches:
            raise RuntimeError(f"No terraform.tfvars.json contains host '{host_name}'.")
        if len(matches) > 1:
            locations = ", ".join(f"{m['site']}/{m['stage']}" for m in matches)
            raise RuntimeError(f"Host '{host_name}' is ambiguous across environments: {locations}.")
        return matches[0]

    def _read_yaml_dict(self, path: Path, root_key: str) -> dict:
        if not path.exists():
            return {}
        try:
            with open(path, "r", encoding="utf-8") as fh:
                data = yaml.safe_load(fh) or {}
            value = data.get(root_key)
            return value if isinstance(value, dict) else {}
        except (OSError, yaml.YAMLError) as exc:
            log.warning("Failed reading YAML config %s: %s", path, exc)
            return {}

    @staticmethod
    def _deep_get(data: dict, path: str):
        cur = data
        for part in path.split("."):
            if not isinstance(cur, dict):
                return None
            cur = cur.get(part)
        return cur

    @staticmethod
    def _first_non_empty(*values):
        for val in values:
            if val is None:
                continue
            text = str(val).strip()
            if text:
                return text
        return None

    @staticmethod
    def _normalize_ssh_public_key(value):
        """Collapse multi-line / PuTTY-exported public keys into a single
        valid authorized_keys line (`<type> <base64> [comment]`)."""
        if value is None:
            return None
        collapsed = " ".join(str(value).split())
        return collapsed or None

    def _build_repo_terraform_inputs(self, tf_context: dict) -> dict:
        site = str(tf_context.get("site") or "").strip()
        stage = str(tf_context.get("stage") or "").strip()
        node_name = str(tf_context.get("node_name") or "").strip()
        iac_root = self.base_git_dir / "iac_controller" / "environments"

        global_vars = self._read_yaml_dict(iac_root / "global" / "01_global_vars.yml", "global_vars")
        site_vars = self._read_yaml_dict(iac_root / "sites" / site / "site_vars.yml", "site_vars")
        stage_vars = self._read_yaml_dict(iac_root / "sites" / site / "stages" / stage / "stage_vars.yml", "stage_vars")
        hardware_hosts = self._read_yaml_dict(iac_root / "sites" / site / "hardware.yml", "hardware_hosts")

        tf_repo_vars: dict = {}
        for src in (global_vars, site_vars, stage_vars):
            for key in ("terraform_vars", "terraform"):
                val = src.get(key)
                if isinstance(val, dict):
                    tf_repo_vars.update(val)

        vault_vars = global_vars.get("vault_vars") if isinstance(global_vars.get("vault_vars"), dict) else {}
        node_tf = {}
        node_cfg = hardware_hosts.get(node_name)
        if isinstance(node_cfg, dict):
            tf_block = node_cfg.get("terraform")
            if isinstance(tf_block, dict):
                node_tf = tf_block

        node_username = self._first_non_empty(node_tf.get("username"))
        node_realm = self._first_non_empty(node_tf.get("realm"))
        node_full_user = (
            f"{node_username}@{node_realm}"
            if node_username and node_realm and "@" not in node_username
            else node_username
        )

        repo_backend = tf_repo_vars.get("backend") if isinstance(tf_repo_vars.get("backend"), dict) else {}
        repo_download = tf_repo_vars.get("download") if isinstance(tf_repo_vars.get("download"), dict) else {}
        repo_proxmox = tf_repo_vars.get("proxmox") if isinstance(tf_repo_vars.get("proxmox"), dict) else {}

        return {
            "proxmox_username": self._first_non_empty(
                tf_repo_vars.get("proxmox_username"),
                repo_proxmox.get("username"),
                node_full_user,
            ),
            "proxmox_password": self._first_non_empty(
                tf_repo_vars.get("proxmox_password"),
                repo_proxmox.get("password"),
                node_tf.get("password"),
            ),
            "ssh_key": self._normalize_ssh_public_key(self._first_non_empty(
                tf_repo_vars.get("ssh_key"),
                tf_repo_vars.get("public_ssh_key"),
                tf_repo_vars.get("root_pub_key"),
                tf_repo_vars.get("ansible_agent_pub_key"),
                vault_vars.get("root_pub_key"),
                vault_vars.get("ansible_agent_pub_key"),
            )),
            "root_password": self._first_non_empty(
                tf_repo_vars.get("root_password"),
                vault_vars.get("root_password"),
            ),
            "backend": {
                "endpoint": self._first_non_empty(
                    repo_backend.get("endpoint"),
                    tf_repo_vars.get("backend_endpoint"),
                ),
                "bucket": self._first_non_empty(
                    repo_backend.get("bucket"),
                    tf_repo_vars.get("backend_bucket"),
                ),
                "region": self._first_non_empty(
                    repo_backend.get("region"),
                    tf_repo_vars.get("backend_region"),
                ),
                "access_key": self._first_non_empty(
                    repo_backend.get("access_key"),
                    tf_repo_vars.get("backend_access_key"),
                ),
                "secret_key": self._first_non_empty(
                    repo_backend.get("secret_key"),
                    tf_repo_vars.get("backend_secret_key"),
                ),
            },
            "download": {
                "datastore_id": self._first_non_empty(
                    repo_download.get("datastore_id"),
                    tf_repo_vars.get("download_datastore_id"),
                ),
                "url": self._first_non_empty(
                    repo_download.get("url"),
                    tf_repo_vars.get("download_url"),
                ),
                "checksum": self._first_non_empty(
                    repo_download.get("checksum"),
                    tf_repo_vars.get("download_checksum"),
                ),
            },
        }

    def _register_terraform_secrets(self, job_id, payload: dict) -> None:
        """The credentials of a Terraform run (they come from Vault or from the
        controller repo) are masked in that job's log."""
        backend = payload.get("backend") if isinstance(payload.get("backend"), dict) else {}
        self._redactor(job_id).add_many([
            payload.get("proxmox_password"), payload.get("root_password"), backend.get("secret_key"),
        ])

    @staticmethod
    def _write_secrets_file(secrets_file: Path, payload: dict) -> None:
        """Write the Terraform render secrets with owner-only perms (0600).

        The payload (backend secret key, root password, SSH keys) is plaintext, so
        it is restricted on disk and must be deleted by the caller once the render
        step has consumed it — it lives under the git-managed inventory_state tree.
        """
        with open(secrets_file, "w", encoding="utf-8") as fh:
            json.dump(payload, fh)
        try:
            os.chmod(secrets_file, 0o600)
        except OSError:
            pass

    def _build_terraform_secrets_payload(self, tf_context: dict) -> tuple[dict, list[str]]:
        missing: list[str] = []
        repo = self._build_repo_terraform_inputs(tf_context)

        def _required(repo_value, secret_key: str, missing_label: str) -> str:
            val = self._first_non_empty(repo_value, self.ctx.get_secret(secret_key))
            if val is None:
                missing.append(missing_label)
                return ""
            return val

        payload = {
            "proxmox_username": _required(
                repo.get("proxmox_username"),
                "iac_tf_proxmox_username",
                "terraform_vars.proxmox_username (or hardware terraform username/realm)",
            ),
            "proxmox_password": _required(
                repo.get("proxmox_password"),
                "iac_tf_proxmox_password",
                "terraform_vars.proxmox_password (or hardware terraform password)",
            ),
            "ssh_key": _required(
                repo.get("ssh_key"),
                "iac_tf_ssh_key",
                "terraform_vars.ssh_key (or global_vars.vault_vars.root_pub_key)",
            ),
            "root_password": _required(
                repo.get("root_password"),
                "iac_tf_root_password",
                "terraform_vars.root_password (or global_vars.vault_vars.root_password)",
            ),
            "backend": {
                "endpoint": self._first_non_empty(
                    self._deep_get(repo, "backend.endpoint"),
                    self.ctx.get_secret("iac_tf_backend_endpoint"),
                    "http://10.100.1.5:9000",
                ),
                "bucket": self._first_non_empty(
                    self._deep_get(repo, "backend.bucket"),
                    self.ctx.get_secret("iac_tf_backend_bucket"),
                    "tfstate",
                ),
                "region": self._first_non_empty(
                    self._deep_get(repo, "backend.region"),
                    self.ctx.get_secret("iac_tf_backend_region"),
                    "us-east-1",
                ),
                "access_key": self._first_non_empty(
                    self._deep_get(repo, "backend.access_key"),
                    self.ctx.get_secret("iac_tf_backend_access_key"),
                    "terraform",
                ),
                "secret_key": _required(
                    self._deep_get(repo, "backend.secret_key"),
                    "iac_tf_backend_secret_key",
                    "terraform_vars.backend.secret_key",
                ),
            },
            "download": {
                "datastore_id": self._first_non_empty(
                    self._deep_get(repo, "download.datastore_id"),
                    self.ctx.get_secret("iac_tf_download_datastore_id"),
                    "local",
                ),
                "url": _required(
                    self._deep_get(repo, "download.url"),
                    "iac_tf_download_url",
                    "terraform_vars.download.url",
                ),
                "checksum": _required(
                    self._deep_get(repo, "download.checksum"),
                    "iac_tf_download_checksum",
                    "terraform_vars.download.checksum",
                ),
            },
        }
        return payload, missing

    async def execute_terraform_docker(
        self,
        *,
        run_rel_dir: str,
        task_name: str,
        job_id: int,
        targets: list[str] | None = None,
        mode: str = "apply",
        force_apply: bool = False,
        host_name: str = "",
        import_specs: list[dict] | None = None,
        dry_run: bool = False,
        state_key: str | None = None,
        stable_rel_dir: str | None = None,
    ) -> tuple[bool, dict]:
        """Run OpenTofu/Terraform in an ephemeral Docker container against a
        rendered run dir.

        - ``targets`` limits the run to specific resource addresses (per-host
          provisioning). ``None`` runs the whole rendered environment.
        - ``mode="plan"`` only computes and prints a plan (read-only "check env",
          never applies). ``mode="apply"`` plans and then applies when allowed.
        - Apply happens only when ``force_apply`` (explicit operator approval) or
          the ``auto_apply`` config is set; otherwise the plan is shown but not
          applied — preserving the safe default for the webhook/auto path.
        - A dry-run job (``dry_run`` or the job's persisted payload) never applies
          and never imports/removes state, whatever ``force_apply``/``auto_apply``
          say: it plans and shows.
        """
        dry = bool(dry_run) or await self._job_is_dry_run(job_id)
        if "active_tasks" not in self.state:
            self.state["active_tasks"] = {}
        self.state["active_tasks"][task_name] = {
            "status": "pulling_image",
            "logs": [],
            "job_id": job_id,
        }
        self._sync_runners(job_id, force=True)
        # ``state_key`` ("tf:<site>_<stage>") names the environment state this run
        # reads/writes; ``stable_rel_dir`` is where a per-job run dir is promoted to.

        safe_task_name = "".join(c if c.isalnum() or c in ".-_" else "-" for c in task_name).strip("-")
        # One container per JOB and task (audit OC-01): the shared name
        # "iac-tf-Terraform-Provision--<host>" let a second job's `docker rm -f`
        # kill the first job's running apply. Nothing is removed before the state
        # lock is held, and then only a leftover of this very job and task.
        c_name = f"iac-tf-j{job_id}-{safe_task_name}"[:120]

        # The binary, the auto-apply switch and the image are settings (Vault):
        # read together, off the loop. The image check may raise — as before,
        # before anything is locked or started.
        tf_bin, auto_apply, tf_image, readonly = await off_loop(lambda: (
            str(self.config.terraform_binary or "tofu").strip(), bool(self.config.auto_apply),
            self._runner_image("terraform"), bool(getattr(self.config, "runner_readonly_mounts", False))))
        target_flags = "".join(f" -target='{t}'" for t in (targets or []))
        run_dir = f"/data/storage/git_repos/{run_rel_dir}"
        do_apply = mode in ("apply", "apply_saved") and not dry and (force_apply or auto_apply)
        if mode == "apply_saved" and not do_apply:
            # Applying a saved plan is never downgraded to "plan and show": the
            # caller decided to apply exactly that file, or nothing runs.
            raise RuntimeError("[TF] A saved plan is only applied with an approval and never in a dry-run job.")
        if dry and mode in ("apply", "import"):
            log.warning("[TF] DRY-RUN job: '%s' plans only — no apply, no state import.", host_name or "(env)")
        if mode == "plan_save":
            # Read-only: compute the plan and keep it as ``tfplan`` in the run dir —
            # the approved-plan flow compares it with the reviewed plan and then
            # applies exactly this file (mode ``apply_saved``).
            action_cmd = f"STEP=plan; {tf_bin} plan -input=false -no-color -out=tfplan{target_flags}"
        elif mode == "apply_saved":
            # No new plan: the file the comparison was made on. tofu refuses it
            # ("Saved plan is stale") when the state changed since it was written.
            action_cmd = f"STEP=apply; {tf_bin} apply -input=false -no-color -auto-approve tfplan"
        elif mode == "state_list":
            # Read-only: list the resources tracked in state. Never plans or applies.
            action_cmd = f"{tf_bin} state list -no-color"
        elif mode in ("plan", "import"):
            # 'import' adopts existing CTs into state (via import_cmd below), then
            # plans to verify the result — it never applies.
            action_cmd = f"{tf_bin} plan -input=false -no-color{target_flags}"
        else:
            plan_cmd = (
                f"{tf_bin} plan -input=false -no-color -out=tfplan{target_flags}"
            )
            apply_cmd = (
                f"STEP=apply; {tf_bin} apply -input=false -no-color -auto-approve tfplan"
                if do_apply
                else f"STEP=show; {tf_bin} show -no-color tfplan"
            )
            action_cmd = f"STEP=plan; {plan_cmd}; {apply_cmd}"
        # Optional adopt-existing step: import a live CT into state before plan/apply
        # so it's reconciled in place, not destroyed/recreated. Guarded (skip if
        # already tracked), every decision is echoed into the job log, and a
        # not-yet-existing CT falls through to apply (see _build_import_cmd).
        import_cmd = ""
        if import_specs and not dry and (mode == "import" or do_apply):
            import_cmd = self._build_import_cmd(tf_bin, import_specs)
        init_cmd = f"{tf_bin} init -input=false -no-color"
        if readonly:
            # The provider cache is read-only. A provider (version) it does not
            # hold cannot be added to it by this run: install into the run dir
            # instead of failing — slower, and said so in the job log, so the
            # cache gets filled deliberately (docs: "Runner-Container: Mounts").
            init_cmd = (f"{{ {init_cmd} || {{ echo '[TF] init with the read-only provider cache failed — "
                        f"retrying without the cache (providers are installed into the run dir)'; "
                        f"unset TF_PLUGIN_CACHE_DIR; {init_cmd}; }}; }}")
        # stderr is folded into stdout so tofu's "Error:" blocks reach the job log
        # in order, and the EXIT trap names the failing step + exit code — before,
        # a failure right after `init` left nothing in the job log but the FATAL.
        shell_cmd = (
            "exec 2>&1; set -euo pipefail; STEP=init; "
            "trap 'rc=$?; if [ \"$rc\" -ne 0 ]; then "
            "echo \"[TF] step <$STEP> failed with exit code $rc\"; fi; exit \"$rc\"' EXIT; "
            f"cd '{run_dir}'; "
            f"{init_cmd}; "
            f"STEP=import; {import_cmd}"
            f"STEP={mode}; {action_cmd}"
        )

        h_git = self.config.host_git_repos_dir
        # Mounts: only this run's directory read-write and the provider cache
        # read-only (setting runner_readonly_mounts), else the whole tree as before.
        tf_mounts = self._terraform_mounts(h_git, run_rel_dir, readonly)
        # Spawned with the docker CLI like the Ansible runner (not via the core's
        # docker:spawn, which cannot set labels): the labels are what abort and
        # restart recovery find the container by (audit OC-02).
        cmd = [
            "docker", "run", "-d", "--name", c_name, "--pull", "always",
            "--label", f"iac_job_id={job_id}", "--label", f"iac_task_name={task_name}",
            "--label", "iac_kind=terraform", "--label", f"iac_tf_mode={mode}",
            "-e", f"IAC_JOB_ID={job_id}", "-e", "TF_IN_AUTOMATION=1", "-e", "CHECKPOINT_DISABLE=1",
            "-e", "TF_PLUGIN_CACHE_DIR=/data/storage/terraform-providers",
            *tf_mounts,
        ]
        # No --rm: a fast-failing tofu run would otherwise vanish before
        # `docker logs -f` drained it and before `docker wait` read the exit code
        # (→ empty output, swallowed error). _watch_detached_runner removes it.
        cmd += ["--entrypoint", "", tf_image, "/bin/sh", "-lc", shell_cmd]

        log.info(
            "Executing Terraform in Docker: scope=%s mode=%s apply=%s host=%s",
            "host" if targets else "environment",
            mode,
            do_apply,
            host_name or "(env)",
        )

        # Order: state lock (cluster-wide, per environment state) → run slot (this
        # process) → container. The lock is given back when the container ended.
        async with self._terraform_state(state_key, job_id, task_name):
            async with self._terraform_run_semaphore:
                log.info("[TF] Acquired terraform run slot for '%s'.", host_name or "(env)")
                self.state["active_tasks"][task_name]["status"] = "running_terraform"
                self._sync_runners(job_id, force=True)
                await self._spawn_terraform_container(c_name, cmd)
                success, _stats = await self._watch_detached_runner(
                    c_name, task_name, job_id, kind="terraform",
                    # Only a run that really applies may meet (and tolerate) Proxmox'
                    # "CT already running"; scoped to the targeted host when there is one.
                    tolerate_already_running=do_apply,
                    tf_host=(host_name if targets else None),
                )
            if stable_rel_dir and stable_rel_dir != run_rel_dir:
                await off_loop(self._promote_run_dir, run_rel_dir, stable_rel_dir, job_id)

        return success, {
            "successful_hosts": 1 if success else 0,
            "failed_hosts": 0 if success else 1,
            "container_created": bool(_stats.get("containers_created", 0)),
            "created_hosts": _stats.get("created_hosts") or [],
            "hosts_to_create": _stats.get("hosts_to_create") or [],
            "hosts_to_destroy": _stats.get("hosts_to_destroy") or [],
            "plan_summary": _stats.get("plan_summary") or "",
            "exit_code": _stats.get("exit_code"),
        }

    _TF_LOCK_POLL_SECONDS = 5.0
    _TF_SPAWN_TIMEOUT_SECONDS = 600.0

    @contextlib.asynccontextmanager
    async def _terraform_state(self, key: str | None, job_id: int, task_name: str):
        """Hold the cluster-wide lock of one Terraform state for a container run.

        The S3 backend has no state locking and the run slot above is per process
        (it does not survive a plugin reload and knows nothing of a second
        runner), so two jobs could run tofu on one environment at once (audit
        OC-01). The lock row belongs to the JOB: it is released when the container
        ended; when the watcher is cancelled (abort, reload) it is deliberately
        NOT released — the container may still be running — and stays with the
        job until that job is closed, after which the next waiter takes it over.
        Waiting is bounded: after ``tf_lock_timeout_seconds`` the job fails with
        a clear message instead of starting a second tofu.
        """
        timeout = int(await off_loop(lambda: getattr(self.config, "tf_lock_timeout_seconds", 1800)))
        async with self._job_lock(
            key, job_id, timeout=timeout,
            waiting=f"[TF] Waiting for Terraform state '{key}'",
            step=f"Waiting for Terraform state {key}",
            refused=(f"[TF] Terraform state '{key}' is in use by job #{{holder}} — '{task_name}' was NOT started "
                     f"(waited {timeout}s). Re-trigger once that job has finished."),
        ):
            yield

    #: How long a rule stage waits for another job's rule stage (see rules_lock).
    _RULES_LOCK_TIMEOUT_SECONDS = 3600

    @contextlib.asynccontextmanager
    async def rules_lock(self, job_id: int):
        """One rule engine at a time, cluster-wide (audit OC-06).

        Rule stages no longer diff only their own commit but everything since the
        marker of the last successful evaluation — two of them running side by
        side would act on the same changes twice. The waiter re-reads the marker
        once it holds the lock and usually finds nothing left to do. Same
        ownership rules as the Terraform state lock (kept on cancellation while
        containers may still run, taken over once the holder job is closed).
        """
        timeout = self._RULES_LOCK_TIMEOUT_SECONDS
        async with self._job_lock(
            "rules", job_id, timeout=timeout,
            waiting="[RULES] Waiting for the rule engine",
            step="Waiting for the rule engine",
            refused=(f"The rule engine is in use by job #{{holder}} — the pending state changes were NOT "
                     f"evaluated by this job (waited {timeout}s). They stay pending and are evaluated by "
                     "the next pipeline that runs the rule engine."),
        ):
            yield

    @contextlib.asynccontextmanager
    async def _job_lock(self, key: str | None, job_id: int, *, timeout: float, waiting: str, step: str,
                        refused: str):
        """Hold lock ``key`` (table ``iac_orchestrator_locks``) for ``job_id``.

        ``waiting``/``step``: log line and job step while another job holds it;
        ``refused``: error text after ``timeout`` seconds (``{holder}`` = job id).
        Without a queue or a real job id nothing is locked (tests, legacy calls).
        """
        queue = getattr(self, "queue", None)
        if not key or queue is None or not job_id or job_id == -1:
            yield
            return
        deadline = time.monotonic() + timeout
        announced = object()
        owner = getattr(self.ctx, "instance_id", None)
        while True:
            acquired, holder = await off_loop(queue.acquire_lock, key, job_id, owner if isinstance(owner, str) else None)
            if acquired:
                break
            if time.monotonic() >= deadline:
                raise RuntimeError(refused.format(holder=holder))
            if holder != announced:
                announced = holder
                log.info(f"{waiting} (in use by job #{holder})…")
                self.push_progress(job_id, progress=None, current_step=f"{step} (job #{holder})")
            await asyncio.sleep(self._TF_LOCK_POLL_SECONDS)
        keep = False
        try:
            yield
        except asyncio.CancelledError:
            keep = True
            raise
        finally:
            if not keep:
                await off_loop(queue.release_lock, key, job_id)

    async def _spawn_terraform_container(self, c_name: str, cmd: list[str]) -> None:
        """``docker run -d`` for a Terraform runner. Called with the state lock and
        the run slot held; removes only a leftover container of the same job+task."""
        if not shutil.which("docker"):
            raise RuntimeError("[TF] docker CLI is not available on this instance.")
        rm = await asyncio.create_subprocess_exec(
            "docker", "rm", "-f", c_name, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        await rm.communicate()
        proc = await asyncio.create_subprocess_exec(
            *cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT)
        try:
            out, _ = await asyncio.wait_for(proc.communicate(), timeout=self._TF_SPAWN_TIMEOUT_SECONDS)
        except asyncio.TimeoutError:
            with contextlib.suppress(Exception):
                proc.kill()
            raise RuntimeError(f"[TF] Terraform spawn timed out after {int(self._TF_SPAWN_TIMEOUT_SECONDS)}s (image pull?).")
        if proc.returncode != 0:
            detail = (out or b"").decode("utf-8", errors="replace").strip()[-500:]
            raise RuntimeError(f"Failed to spawn Terraform runner container: {detail or 'docker run failed'}")

    _RUN_DIR_JOB_RE = re.compile(r"^(?P<stable>.+)__j(?P<job>\d+)$")

    def _promote_run_dir(self, run_rel_dir: str, stable_rel_dir: str, job_id: int) -> None:
        """Finished per-job run dir → its stable name (the one that is versioned in
        inventory_state), and drop leftover run dirs of jobs that are no longer
        running. Called while the state lock is held — never touches the dir of a
        job that may still be using it."""
        src, dst = self.base_git_dir / run_rel_dir, self.base_git_dir / stable_rel_dir
        try:
            if src.is_dir():
                if dst.exists():
                    shutil.rmtree(dst)
                os.replace(src, dst)
        except OSError as exc:
            log.warning("[TF] could not promote run dir %s: %s", src.name, exc)
        queue = getattr(self, "queue", None)
        for sibling in dst.parent.glob(f"{dst.name}__j*"):
            m = self._RUN_DIR_JOB_RE.match(sibling.name)
            if not m or not sibling.is_dir() or int(m.group("job")) == int(job_id or 0):
                continue
            try:
                status = queue.job_status(int(m.group("job"))) if queue is not None else None
            except Exception:
                status = "RUNNING"   # unknown → hands off
            if status == "RUNNING":
                continue
            shutil.rmtree(sibling, ignore_errors=True)

    @staticmethod
    def _build_import_cmd(tf_bin: str, import_specs: list[dict]) -> str:
        """Shell for the guarded adopt step, one block per spec.

        Runs inside the runner prelude ``set -euo pipefail`` with stderr folded
        into stdout, so every decision is echoed and tofu's own errors reach the
        job log. No ``tofu … | grep -q`` pipelines: under ``pipefail`` grep -q
        quitting early SIGPIPEs tofu and a ``$(… | grep)`` without a match
        aborts the whole script (1.4.3–1.5.1: silent "step <import> failed with
        exit code 1"). The state list is snapshotted to a file once instead.

        Cases, per CT (``ref`` = ``<node>/<vmid>`` of the live CT):
        - at the target address and its state ``node_name`` matches → nothing;
        - at the target address but state ``node_name`` names another node, or
          tracked under another ``lxc_*`` module → ``state rm`` + import from the
          live node. A ``state mv`` would keep the old ``node_name``: the refresh
          then reads the CT on the old node, finds nothing, drops it and plans a
          create (the onp-netp-prv case). A failed re-import here is fatal, so
          an apply never tries to create a CT that exists;
        - tracked nowhere → import; failure is non-fatal (not created yet).
        The OpenTofu image has sh+grep+sed but no bash/jq — keep it POSIX.
        """
        sl = ".adopt_state_list"
        parts = [
            f"echo '[adopt] reading state'; "
            f"{tf_bin} state list > {sl}; "
            f"echo \"[adopt] state tracks $(grep -c . {sl} || true) resource(s)\"; "
        ]
        for spec in import_specs:
            addr, ref = spec.get("addr", ""), spec.get("ref", "")
            if not addr or not ref:
                continue
            host = str(spec.get("host") or "").strip()
            want_node = ref.split("/", 1)[0]
            ct_suffix = f'.proxmox_virtual_environment_container.ct["{host}"]' if host else ""
            reimport = (
                f"{tf_bin} import -input=false -no-color '{addr}' '{ref}' || "
                f"{{ echo '[adopt] ERROR: re-import of {addr} from {ref} failed - "
                f"the CT is no longer in state; fix by hand before any apply'; exit 1; }}; "
            )
            # At the target address: the stored node_name must be the live node.
            tracked_block = (
                f"{tf_bin} state show -no-color '{addr}' > .adopt_show || true; "
                "NODE=$(sed -n '/^ *node_name *= *\"/{s/^[^\"]*\"//;s/\".*$//;p;q;}' .adopt_show); "
                "rm -f .adopt_show; "
                f"if [ -n \"$NODE\" ] && [ \"$NODE\" != '{want_node}' ]; then "
                f"echo '[adopt] {addr}'\" is tracked with node_name=$NODE but the CT lives on {want_node} "
                f"- state rm + import from {ref}\"; "
                f"{tf_bin} state rm -no-color '{addr}'; {reimport}"
                f"else echo '[adopt] {addr}'\" already in state (node_name=${{NODE:-?}})\"; fi; "
            )
            move_block = (
                f"OLD=$(grep -F '{ct_suffix}' {sl} | grep -vxF '{addr}' | sed -n 1p || true); "
                "if [ -n \"$OLD\" ]; then "
                f"echo \"[adopt] $OLD is tracked under another node module - state rm + import as \"'{addr}'\" from {ref}\"; "
                f"{tf_bin} state rm -no-color \"$OLD\"; {reimport}"
                "else "
            ) if ct_suffix else ""
            import_block = (
                f"echo '[adopt] {addr} not in state - importing {ref}'; "
                f"{tf_bin} import -input=false -no-color '{addr}' '{ref}' || "
                f"echo '[adopt] import skipped for {addr} (not present yet)'; "
            )
            close_move = "fi; " if ct_suffix else ""
            parts.append(
                f"if grep -qxF '{addr}' {sl}; then {tracked_block}"
                f"else {move_block}{import_block}{close_move}fi; "
            )
        parts.append(f"rm -f {sl}; ")
        return "".join(parts)

    def is_known_site(self, name: str) -> bool:
        """``name`` is a site directory under inventory_state (and not a host)."""
        name = str(name or "").strip()
        if not name or name == "all":
            return False
        site_dir = self.base_git_dir / "inventory_state" / name
        return site_dir.is_dir()

    def is_known_host(self, name: str) -> bool:
        try:
            self._find_terraform_context_for_host(str(name or "").strip().lower())
            return True
        except Exception:
            return False

    async def execute_terraform_provision(
        self, host_name: str, job_id: int, force_apply: bool = False,
        mode: str = "apply", adopt_existing: bool = False, dry_run: bool = False,
    ) -> tuple[bool, dict]:
        host_name = str(host_name or "").strip().lower()
        if not host_name:
            return False, {"successful_hosts": 0, "failed_hosts": 1}

        ctx = await off_loop(self._find_terraform_context_for_host, host_name)
        infra_repo = self.base_git_dir / "infra_engine"
        render_script = infra_repo / "scripts" / "python" / "render_environment.py"
        templates_dir = infra_repo / "terraform-templates"
        if not render_script.exists():
            raise RuntimeError(f"Missing render script: {render_script}")
        if not templates_dir.exists():
            raise RuntimeError(f"Missing templates dir: {templates_dir}")

        # About a dozen Vault reads plus the controller YAML: off the loop.
        secrets_payload, missing = await off_loop(self._build_terraform_secrets_payload, ctx)
        if missing:
            raise RuntimeError(
                "Missing Terraform secret(s): " + ", ".join(sorted(set(missing)))
            )
        self._register_terraform_secrets(job_id, secrets_payload)

        # Per-job run dir (audit OC-01): two jobs for one host used to rmtree and
        # re-render the same directory under each other's running tofu. Only this
        # job ever touches <stable>__j<job>; it becomes <stable> when the run ended.
        stable_rel_dir = f"inventory_state/.terraform_runs/{ctx['env_name']}__{host_name}"
        run_rel_dir = f"{stable_rel_dir}__j{job_id}" if job_id and job_id > 0 else stable_rel_dir
        run_dir = self.base_git_dir / run_rel_dir
        if run_dir.exists():
            shutil.rmtree(run_dir)
        run_dir.mkdir(parents=True, exist_ok=True)

        secrets_file = run_dir / "secrets.json"
        self._write_secrets_file(secrets_file, secrets_payload)

        render_cmd = [
            sys.executable,
            str(render_script),
            "--templates", str(templates_dir),
            "--tfvars", str(ctx["tfvars_path"]),
            "--output", str(run_dir),
            "--env-name", str(ctx["env_name"]),
            "--secrets", str(secrets_file),
        ]
        log.info("Rendering Terraform env for host '%s' using %s", host_name, ctx["tfvars_path"])
        try:
            render_proc = await asyncio.create_subprocess_exec(
                *render_cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT,
                env=render_env(),    # repository code: never the core's environment (OS-06)
            )
            render_out, _ = await render_proc.communicate()
            render_text = render_out.decode("utf-8", errors="replace").strip()
            if render_text:
                for line in render_text.splitlines():
                    log.info(f"[TF-Render] {line}")
            if render_proc.returncode != 0:
                raise RuntimeError("Terraform render failed before runner execution.")
        finally:
            # Plaintext infra secrets must not linger in the git-managed tree.
            try:
                secrets_file.unlink(missing_ok=True)
            except OSError:
                pass

        node_name = ctx["node_name"]
        targets = [
            f'module.download.proxmox_virtual_environment_download_file.tpl["{node_name}"]',
            f'module.lxc_{node_name}.proxmox_virtual_environment_container.ct["{host_name}"]',
        ]

        # Adopt an already-existing CT into state before apply, so Terraform
        # reconciles it in place instead of destroy/recreate. Mirrors the logic of
        # import_existing_cts.sh, but inlined into the runner shell (the OpenTofu
        # image has sh+grep+tofu but not bash/jq/curl). Apply-path only — never
        # mutate state on a read-only plan. mode 'import' adopts-then-plans (no apply).
        import_specs = None
        if adopt_existing and mode in ("apply", "import"):
            try:
                with open(ctx["tfvars_path"], "r", encoding="utf-8") as fh:
                    _tfvars = json.load(fh) or {}
                _cont = (_tfvars.get("containers") or {}).get(host_name) or {}
                _vmid = _cont.get("vm_id")
                if _vmid:
                    import_specs = [{
                        "addr": f'module.lxc_{node_name}.proxmox_virtual_environment_container.ct["{host_name}"]',
                        "ref": f"{node_name}/{_vmid}",
                        "host": host_name,
                    }]
                else:
                    log.warning("adopt_existing: no vm_id for host '%s' in tfvars; skipping import.", host_name)
            except Exception as exc:  # noqa: BLE001
                log.warning("adopt_existing: could not build import spec for '%s': %s", host_name, exc)

        return await self.execute_terraform_docker(
            run_rel_dir=run_rel_dir,
            host_name=host_name,
            targets=targets,
            mode=mode,
            force_apply=force_apply,
            task_name=f"Terraform Provision: {host_name}",
            job_id=job_id,
            import_specs=import_specs,
            dry_run=dry_run,
            state_key=f"tf:{ctx['env_name']}",
            stable_rel_dir=stable_rel_dir,
        )

    def _iter_terraform_environments(self) -> list[dict]:
        """Enumerate rendered Terraform environments that have at least one
        container, returning a context per environment suitable for a
        whole-environment plan/apply (no -target scoping)."""
        environments: list[dict] = []
        inventory_root = self.base_git_dir / "inventory_state"
        if not inventory_root.exists():
            return environments
        seen: set[str] = set()
        for tfvars_path in inventory_root.glob("*/*/terraform/terraform.tfvars.json"):
            try:
                with open(tfvars_path, "r", encoding="utf-8") as fh:
                    tfvars = json.load(fh)
            except Exception as exc:  # noqa: BLE001
                log.warning("Skipping unreadable tfvars %s: %s", tfvars_path, exc)
                continue
            containers = tfvars.get("containers") or {}
            if not containers:
                continue
            try:
                stage = tfvars_path.parents[1].name
                site = tfvars_path.parents[2].name
            except IndexError:
                continue
            env_name = f"{site}_{stage}"
            if env_name in seen:
                continue
            first_host = next(iter(containers))
            first_cfg = containers.get(first_host) or {}
            node_name = first_cfg.get("node_name") or next(
                iter(tfvars.get("proxmox_nodes") or {}), ""
            )
            seen.add(env_name)
            environments.append(
                {
                    "env_name": env_name,
                    "site": site,
                    "stage": stage,
                    "tfvars_path": tfvars_path,
                    "node_name": node_name,
                    "host_count": len(containers),
                    "representative_host": first_host,
                }
            )
        return environments

    async def execute_terraform_environment(
        self, env_ctx: dict, mode: str, job_id: int, force_apply: bool = False
    ) -> tuple[bool, dict]:
        """Render and run OpenTofu for an entire environment (no -target)."""
        env_name = env_ctx["env_name"]
        # ``plan_save`` and ``apply_saved`` are the two halves of an approved apply:
        # they share the run dir of the job's apply ("<env>__apply__j<job>").
        dir_mode = "apply" if mode in ("plan_save", "apply_saved") else mode
        stable_rel_dir = f"inventory_state/.terraform_runs/{env_name}__{dir_mode}"
        run_rel_dir = f"{stable_rel_dir}__j{job_id}" if job_id and job_id > 0 else stable_rel_dir
        if mode == "apply_saved":
            if not (self.base_git_dir / run_rel_dir / "tfplan").is_file():
                raise RuntimeError(f"[TF] No saved plan for environment '{env_name}' in this job — nothing applied.")
            return await self.execute_terraform_docker(
                run_rel_dir=run_rel_dir, host_name=f"env:{env_name}", targets=None, mode="apply_saved",
                force_apply=force_apply, task_name=f"Terraform Apply: {env_name}", job_id=job_id,
                state_key=f"tf:{env_name}", stable_rel_dir=stable_rel_dir,
            )
        ctx = await off_loop(self._find_terraform_context_for_host, env_ctx["representative_host"])

        infra_repo = self.base_git_dir / "infra_engine"
        render_script = infra_repo / "scripts" / "python" / "render_environment.py"
        templates_dir = infra_repo / "terraform-templates"
        if not render_script.exists():
            raise RuntimeError(f"Missing render script: {render_script}")
        if not templates_dir.exists():
            raise RuntimeError(f"Missing templates dir: {templates_dir}")

        secrets_payload, missing = await off_loop(self._build_terraform_secrets_payload, ctx)
        if missing:
            raise RuntimeError(
                "Missing Terraform secret(s): " + ", ".join(sorted(set(missing)))
            )
        self._register_terraform_secrets(job_id, secrets_payload)

        run_dir = self.base_git_dir / run_rel_dir
        if run_dir.exists():
            shutil.rmtree(run_dir)
        run_dir.mkdir(parents=True, exist_ok=True)

        secrets_file = run_dir / "secrets.json"
        self._write_secrets_file(secrets_file, secrets_payload)

        render_cmd = [
            sys.executable,
            str(render_script),
            "--templates", str(templates_dir),
            "--tfvars", str(ctx["tfvars_path"]),
            "--output", str(run_dir),
            "--env-name", str(env_name),
            "--secrets", str(secrets_file),
        ]
        log.info("Rendering Terraform environment '%s' (%s)", env_name, mode)
        try:
            render_proc = await asyncio.create_subprocess_exec(
                *render_cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT,
                env=render_env(),    # repository code: never the core's environment (OS-06)
            )
            render_out, _ = await render_proc.communicate()
            render_text = render_out.decode("utf-8", errors="replace").strip()
            if render_text:
                for line in render_text.splitlines():
                    log.info(f"[TF-Render] {line}")
            if render_proc.returncode != 0:
                raise RuntimeError("Terraform render failed before runner execution.")
        finally:
            # Plaintext infra secrets must not linger in the git-managed tree.
            try:
                secrets_file.unlink(missing_ok=True)
            except OSError:
                pass

        verb = {"plan": "Plan", "plan_save": "Plan (approved)"}.get(mode, "Apply")
        return await self.execute_terraform_docker(
            run_rel_dir=run_rel_dir,
            host_name=f"env:{env_name}",
            targets=None,
            mode=mode,
            force_apply=force_apply,
            task_name=f"Terraform {verb}: {env_name}",
            job_id=job_id,
            state_key=f"tf:{env_name}",
            # The saved plan stays in the job's run dir until it was applied.
            stable_rel_dir=None if mode == "plan_save" else stable_rel_dir,
        )

    async def pinned_controller_sha(self, context: dict | None = None) -> str:
        """The iac-controller commit this pipeline generated its state from: the
        one pinned in the pipeline prefix (state lock held), else the working
        tree's HEAD right now. ``""`` when unknown."""
        pinned = str((context or {}).get("iac_controller_sha") or "")
        if pinned:
            return pinned
        try:
            return str(await self.repo_head_sha("iac_controller") or "")
        except Exception as exc:
            log.warning(f"[TF] iac-controller commit not readable: {exc}")
            return ""

    async def _store_pending_plan(self, job_id: int, pending_envs: dict, controller_sha: str | None) -> None:
        """Persist the plan awaiting approval together with what an approval is
        bound to: the controller commit and a fingerprint per environment."""
        await off_loop(self.db.update_state, "pending_infra_plan", {
            "job_id": job_id,
            "planned_at": datetime.now(timezone.utc).isoformat(),
            "controller_sha": str(controller_sha or ""),
            "envs": plan_binding.with_fingerprints(pending_envs),
        }, "latest")

    def _discard_saved_plans(self, environments: list[dict], job_id: int) -> None:
        """Remove this job's run dirs of an approved apply that was not carried out
        (they hold a plan file that must not be applied later). Sync: thread."""
        if not job_id or job_id <= 0:
            return          # without a job id the run dir is the shared stable one
        for env_ctx in environments:
            run_dir = self.base_git_dir / f"inventory_state/.terraform_runs/{env_ctx['env_name']}__apply__j{job_id}"
            shutil.rmtree(run_dir, ignore_errors=True)

    async def _apply_reviewed_plan(self, environments: list[dict], job_id: int, reviewed: dict,
                                   controller_sha: str | None, dry: bool) -> tuple[bool, dict]:
        """Apply the plan an operator reviewed — or nothing (audit OS-12).

        1. Plan every environment again, read-only, and keep each plan as a file.
        2. Compare the fingerprints with the reviewed ones. Any difference (an
           environment gained or lost changes, other counts, other hosts): nothing
           is applied, the fresh plan becomes the new pending plan.
        3. Apply exactly the saved plan files. tofu refuses a file whose state
           changed since step 1, so nothing but the compared plan can be applied.
        """
        envs_total = len(environments)
        result = {"successful_hosts": 0, "failed_hosts": 0, "skipped": 0, "environments": envs_total,
                  "created_hosts": [], "pending_envs": 0}
        fresh: dict[str, dict] = {}
        planned: list[dict] = []
        for env_ctx in environments:
            env = env_ctx["env_name"]
            log.info("Infra apply (approved plan): planning environment '%s' (%d host(s))", env, env_ctx["host_count"])
            try:
                ok, stats = await self.execute_terraform_environment(env_ctx, "plan_save", job_id)
            except RuntimeError as exc:
                msg = str(exc)
                if "Missing Terraform secret" in msg or "render failed" in msg.lower():
                    # Not configured: it was skipped when the plan was reviewed, too.
                    log.warning("Infra apply: skipping unconfigured env '%s' (%s).", env, msg)
                    result["skipped"] += 1
                    continue
                ok, stats = False, {"error": msg}
            except Exception as exc:  # noqa: BLE001
                ok, stats = False, {"error": str(exc)}
            if not ok:
                detail = f": {stats['error']}" if isinstance(stats, dict) and stats.get("error") else ""
                log.error("Infra apply: the plan of env '%s' failed%s — nothing is applied.", env, detail)
                result.update(failed_hosts=1, refused=(
                    f"The plan of environment '{env}' could not be computed{detail} — it cannot be compared with "
                    "the reviewed plan, so NOTHING was applied. The reviewed plan stays pending."))
                await off_loop(self._discard_saved_plans, environments, job_id)
                return False, result
            planned.append(env_ctx)
            if isinstance(stats, dict) and stats.get("plan_summary"):
                fresh[env] = {"summary": stats.get("plan_summary"),
                              "hosts_to_create": stats.get("hosts_to_create") or [],
                              "hosts_to_destroy": stats.get("hosts_to_destroy") or []}

        diffs = plan_binding.differences(reviewed.get("expected"), plan_binding.fingerprints(fresh))
        if diffs:
            for line in diffs:
                log.error(f"[TF] Plan differs from the reviewed plan — {line}")
            if fresh:
                await self._store_pending_plan(job_id, fresh, controller_sha)
            else:
                await off_loop(self.db.update_state, "pending_infra_plan", {}, "latest")
            result.update(pending_envs=len(fresh), refused=(
                "The plan is not the one that was reviewed — NOTHING was applied. " + "; ".join(diffs)[:600]
                + (f". The fresh plan (job #{job_id}) awaits review." if fresh else
                   ". There is nothing left to apply.")))
            await off_loop(self._discard_saved_plans, environments, job_id)
            return False, result
        log.info("[TF] The plan matches the reviewed plan (%d environment(s) with changes).", len(fresh))
        if dry:
            log.warning("[TF] DRY-RUN job: the approved plan was verified, nothing is applied.")
            result["pending_envs"] = len(fresh)
            await off_loop(self._discard_saved_plans, environments, job_id)
            return True, result

        overall_ok = True
        for env_ctx in planned:
            env = env_ctx["env_name"]
            if env not in fresh:
                log.info("Infra apply: environment '%s' has no changes — nothing to apply.", env)
                result["successful_hosts"] += 1
                await off_loop(self._discard_saved_plans, [env_ctx], job_id)
                continue
            try:
                ok, stats = await self.execute_terraform_environment(env_ctx, "apply_saved", job_id, force_apply=True)
            except Exception as exc:  # noqa: BLE001
                log.error("Infra apply failed for env '%s': %s", env, exc)
                ok, stats = False, {}
            for host in (stats.get("created_hosts") or []) if isinstance(stats, dict) else []:
                if host not in result["created_hosts"]:
                    result["created_hosts"].append(host)
            if ok:
                result["successful_hosts"] += 1
            else:
                result["failed_hosts"] += 1
                overall_ok = False
        log.info("Infra apply summary: %d ok, %d failed, %d skipped (of %d env).",
                 result["successful_hosts"], result["failed_hosts"], result["skipped"], envs_total)
        if overall_ok:
            await off_loop(self.db.update_state, "pending_infra_plan", {}, "latest")
        return overall_ok, result

    async def execute_terraform_infra(
        self, mode: str, job_id: int, force_apply: bool = False, *,
        reviewed: dict | None = None, controller_sha: str | None = None,
    ) -> tuple[bool, dict]:
        """Run a whole-infrastructure plan or apply across every non-empty
        Terraform environment.

        ``controller_sha``: the iac-controller commit the state was generated
        from — stored with a pending plan. ``reviewed`` (``mode="apply"``): the
        approval of a pending plan, ``{"controller_sha", "expected": {env:
        fingerprint}}`` — the apply is then bound to that plan
        (:meth:`_apply_reviewed_plan`).
        """
        # Read once for the bookkeeping below; execute_terraform_docker enforces it.
        dry = await self._job_is_dry_run(job_id)
        environments = await off_loop(self._iter_terraform_environments)
        if not environments:
            log.warning("No Terraform environments with containers found; nothing to %s.", mode)
            return True, {"successful_hosts": 0, "failed_hosts": 0, "environments": 0}
        if mode == "apply" and reviewed is not None:
            return await self._apply_reviewed_plan(environments, job_id, reviewed, controller_sha, dry)

        overall_ok = True
        succeeded = 0
        failed = 0
        skipped = 0
        created_hosts: list[str] = []
        pending_envs: dict[str, dict] = {}
        for env_ctx in environments:
            log.info(
                "Infra %s: environment '%s' (%d host(s))",
                mode,
                env_ctx["env_name"],
                env_ctx["host_count"],
            )
            try:
                ok, _stats = await self.execute_terraform_environment(
                    env_ctx, mode, job_id, force_apply=force_apply
                )
            except RuntimeError as exc:
                # Environments that are not yet configured (missing secret/render
                # inputs) are skipped rather than failing the whole infra run, so
                # configured environments still plan/apply cleanly.
                msg = str(exc)
                if "Missing Terraform secret" in msg or "render failed" in msg.lower():
                    log.warning(
                        "Infra %s: skipping unconfigured env '%s' (%s).",
                        mode,
                        env_ctx["env_name"],
                        msg,
                    )
                    skipped += 1
                    continue
                log.error("Infra %s failed for env '%s': %s", mode, env_ctx["env_name"], exc)
                ok = False
                _stats = {}
            except Exception as exc:  # noqa: BLE001
                log.error("Infra %s failed for env '%s': %s", mode, env_ctx["env_name"], exc)
                ok = False
                _stats = {}
            if isinstance(_stats, dict):
                for h in _stats.get("created_hosts") or []:
                    if h not in created_hosts:
                        created_hosts.append(h)
                # A "Plan: X to add, ..." line only appears when resources actually
                # change (output-only diffs don't print one) — its presence is the
                # signal that this environment has real changes awaiting approval.
                if ok and mode == "plan" and _stats.get("plan_summary"):
                    pending_envs[env_ctx["env_name"]] = {
                        "summary": _stats.get("plan_summary"),
                        "hosts_to_create": _stats.get("hosts_to_create") or [],
                        "hosts_to_destroy": _stats.get("hosts_to_destroy") or [],
                    }
            if ok:
                succeeded += 1
            else:
                failed += 1
                overall_ok = False
        log.info(
            "Infra %s summary: %d ok, %d failed, %d skipped (of %d env).",
            mode, succeeded, failed, skipped, len(environments),
        )

        # Review-and-approve flow: a successful fleet plan with real changes is
        # persisted as the pending plan (UIs surface an Apply button for it); a
        # clean plan or a successful apply clears it.
        if overall_ok:
            if mode == "plan":
                if pending_envs:
                    await self._store_pending_plan(job_id, pending_envs, controller_sha)
                    log.info(
                        "Infra plan left %d environment(s) with pending changes — awaiting operator approval.",
                        len(pending_envs),
                    )
                else:
                    await off_loop(self.db.update_state, "pending_infra_plan", {}, "latest")
            elif mode == "apply" and not dry:
                # A dry-run "apply" applied nothing: the reviewed plan stays pending.
                await off_loop(self.db.update_state, "pending_infra_plan", {}, "latest")

        return overall_ok, {
            "successful_hosts": succeeded,
            "failed_hosts": failed,
            "skipped": skipped,
            "environments": len(environments),
            "created_hosts": created_hosts,
            "pending_envs": len(pending_envs),
        }

    async def execute_ansible_docker(self, playbook_subpath: str, inventory_subpath: str, limit: str = None, extra_vars: dict = None, task_name: str = "global", job_id: int = 0, ssh_key_secret: str = "ansible_ssh_key", remote_user: str = "ansible-agent", extra_roles_paths: list = None, check_mode: bool = False):
        """Run one ansible-playbook in a detached runner container.

        ``check_mode`` adds ``--check`` (dry-run, nothing is changed). It is an
        explicit per-call decision of the caller (job payload ``dry_run`` or the
        rule engine's auto_apply gate). The global ``auto_apply`` switch no longer
        turns every Ansible run into a dry-run: before 1.5.6 single_service
        deploys ran ``--check`` and reported SUCCESS while changing nothing.
        """
        key_path = None # Safe default so the 'finally' block doesn't crash on early exit
        
        if not shutil.which("docker"): return False, {"successful_hosts": 0, "failed_hosts": 0}

        # The job's persisted mode wins over the caller's flag: a stage that does
        # not pass check_mode can never run a dry-run job for real (audit OS-08).
        if not check_mode and await self._job_is_dry_run(job_id):
            log.warning(f"DRY-RUN job #{job_id}: forcing --check for {playbook_subpath}.")
            check_mode = True

        if "active_tasks" not in self.state: self.state["active_tasks"] = {}
        self.state["active_tasks"][task_name] = {
            "status": "pulling_image",
            "logs": [],
            "job_id": job_id,
            "check_mode": bool(check_mode),
        }
        self._sync_runners(job_id, force=True)

        # Four Vault round trips per playbook run — off the loop (audit OC-08 B3).
        reg_url, reg_user, reg_token, ssh_key = await off_loop(lambda: (
            self.ctx.get_secret("ansible_registry_url"), self.ctx.get_secret("ansible_registry_user"),
            self.ctx.get_secret("ansible_registry_token"), self.ctx.get_secret(ssh_key_secret)))
        if reg_url and reg_user and reg_token and registry_host(reg_url) not in allowed_registry_hosts():
            # The registry token is only ever sent to a registry of the runner
            # image allowlist, whatever the stored URL says.
            log.error(f"Registry login skipped: '{registry_label(reg_url)}' is not part of the runner image allowlist.")
            reg_token = None
        if reg_url and reg_user and reg_token:
            # Token on stdin only; the helper never echoes the command and masks the
            # credential (and what is derived from it) in whatever docker printed.
            login_ok, login_note = await docker_login(reg_url, reg_user, reg_token)
            if not login_ok:
                log.warning(f"Registry login to '{registry_label(reg_url)}' failed: {login_note}")

        if not ssh_key:
            # Only a vetted label is logged, never the caller-supplied slot name itself
            # (it is the *name* of a Vault key, but nothing that reaches a log may be
            # derived from a secret-named value; an unknown slot is reported generically).
            slot = _SSH_KEY_SLOT_LABELS.get(ssh_key_secret, "custom SSH key slot")
            log.error(f"Ansible run aborted: Vault entry '{slot}' is not set.")
            return False, {"successful_hosts": 0, "failed_hosts": 0}

        # Use services_dir for temporary key exchange because its volume mount is proven to be correctly mapped
        key_filename = f"ansible_id_rsa_{uuid.uuid4().hex[:8]}"
        key_dir = self.config.services_dir / ".iac_keys"
        key_dir.mkdir(parents=True, exist_ok=True)
        key_path = key_dir / key_filename
        
        with open(key_path, "w") as f: f.write(ssh_key.replace('\\n', '\n').strip() + '\n')
        os.chmod(key_path, 0o600)

        try:
            # In a Docker-in-Docker setup, bind mounts require the physical host's path.
            h_git = self.config.host_git_repos_dir
            h_svc = self.config.host_services_dir
            
            safe_task_name = "".join(c if c.isalnum() or c in ".-_" else "-" for c in task_name).strip("-")
            # Include the target host in the container name to prevent conflicts when
            # the same service deploys to multiple hosts in parallel (e.g., docker-dev
            # and docker-devops both deploying aac-docker-to-dns at the same time).
            host_slug = ""
            if limit:
                # limit may be "docker-dev:&service_aac_docker_to_dns" — extract hostname part
                raw_host = limit.split(":")[0].strip()
                host_slug = "-" + "".join(c if c.isalnum() or c in ".-_" else "-" for c in raw_host).strip("-")
            c_name = f"aac-runner-{safe_task_name}{host_slug}"
            
            await asyncio.create_subprocess_exec("docker", "rm", "-f", c_name, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)

            # Deploy from this job's immutable inventory snapshot (pinned right after its
            # own generation) so a concurrent pipeline regenerating the shared
            # inventory_state can't change what this run reads. Fall back to the live
            # shared inventory for call paths that never generated a snapshot.
            inv_root = "inventory_state"
            if job_id and self._job_inventory_snapshot_dir(job_id).exists():
                inv_root = f".job_snapshots/job_{job_id}/inventory_state"

            # Native/ansible deploys append the per-run rendered build roles dir
            # (container-local /tmp/aac_builds/_ansible_roles/<service>, published
            # by cd_rollout_single_service_ansible.yml) so `include_role:
            # name=service` resolves. The shared config_engine roles stay first.
            ansible_roles_path = "/data/storage/git_repos/config_engine/roles"
            if extra_roles_paths:
                ansible_roles_path += ":" + ":".join(str(p) for p in extra_roles_paths)

            # Image and diff mode are settings (Vault). The image check may raise
            # — inside this try, so the task ends as "error" as before.
            ansible_image, diff_mode, readonly = await off_loop(lambda: (
                self._runner_image("ansible"), getattr(self.config, "ansible_diff_mode", "dry_run"),
                bool(getattr(self.config, "runner_readonly_mounts", False))))
            mounts = await off_loop(self._ansible_mounts, job_id, h_git, h_svc, readonly)

            cmd = [
                "docker", "run", "-d", "--name", c_name, "--pull", "always",
                "--label", f"iac_job_id={job_id}", "--label", f"iac_task_name={task_name}",
                "--label", "iac_kind=ansible",
                "-e", f"IAC_JOB_ID={job_id}",
                *mounts,
                "-e", "ANSIBLE_HOST_KEY_CHECKING=False", "-e", "PYTHONUNBUFFERED=1", "-e", "ANSIBLE_NOCOLOR=1", "-e", "ANSIBLE_DEPRECATION_WARNINGS=0", "-e", "ANSIBLE_INTERPRETER_PYTHON=auto_silent",
                "-e", f"ANSIBLE_ROLES_PATH={ansible_roles_path}", "-e", "PYTHONPATH=/data/storage/git_repos/aac_factory/scripts",
                "--entrypoint", "",
                ansible_image,
                "/bin/sh", "-c", 
                "mkdir -p /root/.ssh && cp \"$1\" /root/.ssh/id_rsa && chmod 600 /root/.ssh/id_rsa && shift && exec \"$@\"", 
                "--", f"/data/storage/services/.iac_keys/{key_filename}",
                "ansible-playbook", "-i", f"/data/storage/git_repos/{inv_root}/{inventory_subpath}", f"/data/storage/git_repos/config_engine/{playbook_subpath}",
                "-u", remote_user,
            ]
            # --diff prints the rendered content of every templated file — the
            # service's stack.env with its secrets included — into the job log
            # (audit OS-07). Default: only for dry-runs; never for real deploys.
            if diff_mode == "always" or (diff_mode == "dry_run" and check_mode):
                cmd.append("--diff")
            if limit: cmd.extend(["--limit", limit])
            if extra_vars:
                for k, v in extra_vars.items(): cmd.extend(["-e", f"{k}={v}"])
            if check_mode:
                cmd.append("--check")
                log.warning(
                    f"DRY-RUN: {playbook_subpath} runs with ansible --check; "
                    "nothing is changed on the target hosts."
                )

            dry_tag = " [DRY-RUN --check]" if check_mode else ""
            log.info(f"Executing: {playbook_subpath} (Limit: {limit or 'None'}){dry_tag}")
            self.state["active_tasks"][task_name]["status"] = "running_ansible"
            self._sync_runners(job_id, force=True)

            proc = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT)
            stdout, _ = await proc.communicate()
            
            if proc.returncode != 0:
                error_msg = stdout.decode('utf-8', errors='replace').strip()
                raise RuntimeError(f"Failed to spawn Docker runner container: {error_msg}")

            return await self._watch_detached_runner(c_name, task_name, job_id, kind="ansible")
        except Exception as e:
            log.error(f"Docker Execution Error: {e}")
            if "active_tasks" in self.state and task_name in self.state["active_tasks"]:
                self.state["active_tasks"][task_name]["status"] = "error"
                self._sync_runners(job_id, force=True)
            return False, {"successful_hosts": 0, "failed_hosts": 0}
        finally:
            if key_path and os.path.exists(key_path):
                try: os.remove(key_path)
                except Exception: pass

    def _organize_host_provision_tasks(self, pipeline, context):
        """Group host_provision stages into named tasks for tracking."""
        tasks = []
        
        # Group stages into logical tasks
        task_groups = {
            "terraform_provision": [],
            "compliance_bootstrap": [],
            "service_rollout": [],
            "finalize": []
        }
        
        for stage in pipeline:
            stage_name = stage.__class__.__name__
            if stage_name in ["TerraformProvisionStage"]:
                task_groups["terraform_provision"].append(stage)
            elif stage_name in ["ComplianceBootstrapStage"]:
                task_groups["compliance_bootstrap"].append(stage)
            elif stage_name in ["ServiceDeployStage"]:
                task_groups["service_rollout"].append(stage)
            else:
                # Other stages (TriggerHostRolloutStage, etc.) go to finalize
                task_groups["finalize"].append(stage)
        
        # Create PipelineTask objects for non-empty groups
        task_num = 1
        host_name = ""
        if context and context.get("host_name"):
            host_name = context["host_name"]
        
        for task_name, stages in task_groups.items():
            if stages:
                if task_name == "terraform_provision":
                    label = f"Terraform Provision: {host_name}" if host_name else "Terraform Provision"
                elif task_name == "compliance_bootstrap":
                    label = f"Compliance Bootstrap: {host_name}" if host_name else "Compliance Bootstrap"
                elif task_name == "service_rollout":
                    label = f"Service Deployment: {host_name}" if host_name else "Service Deployment"
                else:
                    label = "Finalize"
                
                task = PipelineTask(task_num, task_name, label, stages)
                tasks.append(task)
                task_num += 1
        
        return tasks

    async def _execute_tasks(self, job_id, tasks, context):
        """Execute pipeline tasks with tracking, logging, and DB persistence."""
        import time
        
        total_tasks = len(tasks)
        task_results = []
        flat_total = sum(len(t.stages) for t in tasks)
        flat_index = 0
        
        for task in tasks:
            task.start_time = time.time()
            log.info(f"=== TASK [{task.task_num}/{total_tasks}] {task.task_label} ===")
            
            try:
                for idx, stage in enumerate(task.stages):
                    # Update progress per stage within task
                    stage_pct = int(((task.task_num - 1 + idx / len(task.stages)) / total_tasks) * 50)
                    self._mark_stage(job_id, flat_index, flat_total, stage, stage_pct,
                                     f"[Task {task.task_num}/{total_tasks}] {stage.name}")
                    flat_index += 1
                    
                    log.info(f"  → Stage: {stage.name}")
                    res = await stage.run(self, context)
                    if not res.success:
                        raise RuntimeError(f"Stage '{stage.name}' failed: {res.message}")
                    
                    if context.get("stop_pipeline"):
                        log.info("[SYSTEM] Pipeline stopped gracefully by a stage.")
                        context["task_stopped"] = True
                        break
                
                if context.get("task_stopped"):
                    task.status = "stopped"
                    break
                
                task.status = "success"
                log.info(f"✓ TASK [{task.task_num}/{total_tasks}] COMPLETED: {task.task_label}")
            
            except Exception as e:
                task.status = "failed"
                task.error = str(e)
                log.error(f"✗ TASK [{task.task_num}/{total_tasks}] FAILED: {task.task_label}")
                log.error(f"  Error: {task.error}")
                raise  # Re-raise to stop pipeline on task failure
            
            finally:
                task.end_time = time.time()
                duration_ms = task.get_duration_ms()
                task_results.append({
                    "task_num": task.task_num,
                    "task_name": task.task_name,
                    "task_label": task.task_label,
                    "status": task.status,
                    "duration_ms": duration_ms,
                    "error": task.error
                })
                
                # Insert task record into database
                try:
                    await off_loop(
                        self.db.insert_job_task,
                        job_id=job_id,
                        task_num=task.task_num,
                        task_name=task.task_name,
                        task_label=task.task_label,
                        start_time=task.start_time,
                        end_time=task.end_time,
                        duration_ms=duration_ms,
                        status=task.status,
                        error=task.error
                    )
                except Exception as e:
                    log.warning(f"Failed to insert task record: {e}")
        
        # Print task summary
        self._print_task_summary(task_results, total_tasks)

    def _print_task_summary(self, task_results, total_tasks):
        """Print summary of completed tasks."""
        if not task_results:
            return
        
        total_duration_ms = sum(r.get("duration_ms", 0) for r in task_results)
        total_duration_s = total_duration_ms / 1000
        
        log.info("\n" + "=" * 70)
        log.info("TASK SUMMARY")
        log.info("=" * 70)
        
        for result in task_results:
            status_icon = "✓" if result["status"] == "success" else "✗" if result["status"] == "failed" else "⊘"
            duration_s = result.get("duration_ms", 0) / 1000
            log.info(f"{status_icon} Task {result['task_num']}/{total_tasks}: {result['task_label']} ({duration_s:.1f}s) [{result['status'].upper()}]")
            if result.get("error"):
                log.info(f"    Error: {result['error']}")
        
        log.info("-" * 70)
        log.info(f"Total duration: {total_duration_s:.1f}s")
        log.info("=" * 70 + "\n")
