"""
Pure mapping functions: validated SSoT config  ->  Terraform state dict.

No I/O, no globals, fully unit-testable. Two concerns:

  * ``build_providers`` -- every ``hardware_host`` with ``terraform.is_used``
    becomes a provider connection entry (Proxmox endpoint metadata, no secrets).
  * ``build_containers`` -- every ``host`` with ``terraform.is_managed`` becomes a
    fully-defaulted LXC container object matching the reference proxmox_lxc
    schema, carrying ``roles``/``services`` for the downstream Ansible bridge.

The functions never raise on a single bad host; they skip it and record a
warning so one malformed entry can't abort the whole generation.
"""
from __future__ import annotations

import logging
from typing import Any, Dict, List

from .schema import (
    CONTAINER_DEFAULTS,
    CONTAINER_PASSTHROUGH,
    CONTAINER_REQUIRED,
    KEY_CONTAINERS,
    KEY_PROVIDERS,
    MOUNT_POINT_DEFAULTS,
    MOUNT_POINT_REQUIRED,
    PROVIDER_PUBLIC_FIELDS,
)

_log = logging.getLogger("IaC:Generator:TerraformGen")

# Short-form aliases accepted in hosts.yml terraform blocks.
# Keys are the alias names; values are the canonical schema field names.
_FIELD_ALIASES: Dict[str, str] = {
    "ram": "memory",
    "disk": "disk_size",
}


def _truthy(value: Any) -> bool:
    """Tolerant boolean coercion (handles real bools and 'true'/'false' strings)."""
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return value.strip().lower() in ("true", "1", "yes", "on")
    return bool(value)


def _collect_roles(host: Dict[str, Any]) -> List[str]:
    """Merge baseline_roles + roles + host_roles, de-duplicated, order preserved."""
    seen: Dict[str, None] = {}
    for key in ("baseline_roles", "roles", "host_roles"):
        for role in host.get(key) or []:
            if isinstance(role, str) and role and role not in seen:
                seen[role] = None
    return list(seen.keys())


def _collect_services(host: Dict[str, Any]) -> List[str]:
    """Extract service names for the Terraform -> Ansible metadata bridge."""
    names: List[str] = []
    for svc in host.get("services") or []:
        if isinstance(svc, dict) and svc.get("name"):
            names.append(svc["name"])
        elif isinstance(svc, str) and svc:
            names.append(svc)
    return names


_PROXMOX_API_PORT = 8006


def _endpoint_url(value: str) -> str:
    """Full API URL for a provider endpoint (bpg/proxmox needs https://HOST:PORT).

    A complete URL is kept. Otherwise the default API port is added only when
    none is given, and an IPv6 literal is bracketed — "host:8006" used to become
    "https://host:8006:8006" and "fd00::5" "https://fd00::5:8006".
    """
    import ipaddress

    text = value.strip()
    if text.startswith(("http://", "https://")):
        return text
    host, port = text, None
    if text.startswith("["):                       # [v6] or [v6]:port
        end = text.find("]")
        if end > 0:
            host, rest = text[1:end], text[end + 1:]
            port = rest[1:] if rest.startswith(":") and rest[1:].isdigit() else None
    elif text.count(":") == 1:                     # host:port / v4:port
        candidate, maybe_port = text.split(":", 1)
        if maybe_port.isdigit():
            host, port = candidate, maybe_port
    try:
        if ipaddress.ip_address(host).version == 6:
            host = f"[{host}]"
    except ValueError:
        pass                                       # a host name
    return f"https://{host}:{port or _PROXMOX_API_PORT}"


def _normalise_mount_points(name: str, raw: Any, log: logging.Logger) -> List[Dict[str, Any]]:
    """
    Validate the optional ``mount_points`` list of a host's terraform block.

    Each entry describes an extra Proxmox volume mount point (mp0..mpN):
    ``volume`` (full volume id, e.g. ``local-fast:vm-2052-disk-0``, or a bare
    storage id to allocate a new volume), ``path`` (mount path inside the CT),
    ``size`` (e.g. ``100G``; a bare number means GiB) and ``backup`` (bool).
    A malformed entry is skipped with a warning so it can never produce a
    half-formed ``mount_point`` block (which could make a plan detach a volume).
    """
    if raw is None:
        return []
    if not isinstance(raw, list):
        log.warning(f"Terraform: host '{name}': mount_points must be a list; ignoring.")
        return []
    result: List[Dict[str, Any]] = []
    for idx, entry in enumerate(raw):
        if not isinstance(entry, dict):
            log.warning(f"Terraform: host '{name}': mount_points[{idx}] is not a mapping; skipping.")
            continue
        missing = [f for f in MOUNT_POINT_REQUIRED if entry.get(f) in (None, "")]
        if missing:
            log.warning(
                f"Terraform: host '{name}': mount_points[{idx}] missing {missing}; skipping."
            )
            continue
        mp: Dict[str, Any] = dict(MOUNT_POINT_DEFAULTS)
        mp["volume"] = str(entry["volume"])
        mp["path"] = str(entry["path"])
        size = entry["size"]
        # A bare number is GiB; the provider expects a string such as "100G".
        mp["size"] = f"{size}G" if isinstance(size, (int, float)) and not isinstance(size, bool) else str(size)
        if entry.get("backup") is not None:
            mp["backup"] = _truthy(entry["backup"])
        result.append(mp)
    return result


def build_providers(config: Dict[str, Any], log: logging.Logger = _log) -> Dict[str, Any]:
    """Map hardware_hosts with terraform.is_used into provider connection entries."""
    providers: Dict[str, Any] = {}
    for name, details in (config.get("hardware_hosts") or {}).items():
        if not isinstance(details, dict):
            continue
        tf = details.get("terraform")
        if not isinstance(tf, dict) or not _truthy(tf.get("is_used")):
            continue

        entry: Dict[str, Any] = {}
        for field in PROVIDER_PUBLIC_FIELDS:
            if tf.get(field) is not None:
                entry[field] = tf[field]
        # Endpoint defaults to the node's management address when not explicit.
        # bpg/proxmox requires a full URL (https://HOST:8006).
        if "endpoint" not in entry:
            addr = tf.get("endpoint") or details.get("ansible_host") or details.get("ip")
            if addr:
                entry["endpoint"] = addr
        if "endpoint" in entry and entry["endpoint"]:
            entry["endpoint"] = _endpoint_url(str(entry["endpoint"]))
        entry["node_name"] = name
        providers[name] = entry
    return providers


def _node_container_defaults(node_name: str | None, hardware_hosts: Dict[str, Any]) -> Dict[str, Any]:
    """Return the ``container_defaults`` block for the named hypervisor, or ``{}``."""
    if not node_name or not isinstance(hardware_hosts, dict):
        return {}
    node = hardware_hosts.get(node_name)
    if not isinstance(node, dict):
        return {}
    defaults = node.get("container_defaults")
    return dict(defaults) if isinstance(defaults, dict) else {}


def build_container(
    name: str,
    host: Dict[str, Any],
    hardware_hosts: Dict[str, Any] | None = None,
    log: logging.Logger = _log,
) -> Dict[str, Any]:
    """
    Build one fully-defaulted container object, or return ``{}`` if the host is
    missing a required field (caller skips it).

    Defaults are applied in three layers (last wins):
      1. Schema-level ``CONTAINER_DEFAULTS`` (hardcoded fallbacks).
      2. Hypervisor-level ``container_defaults`` from the matching hardware_host
         entry (e.g. bridge/vlan for the Proxmox node the container lands on).
      3. Host-level terraform block fields (explicit per-host overrides).
    """
    tf = host.get("terraform")
    if not isinstance(tf, dict):
        return {}

    # Normalise short-form aliases (e.g. ram→memory, disk→disk_size).
    # Build a copy so we never mutate the caller's data.
    tf = dict(tf)
    for alias, canonical in _FIELD_ALIASES.items():
        if alias in tf and canonical not in tf:
            tf[canonical] = tf.pop(alias)

    missing = [f for f in CONTAINER_REQUIRED if tf.get(f) in (None, "")]
    if missing:
        log.warning(
            f"Terraform: managed host '{name}' is missing required field(s) "
            f"{missing}; skipping to avoid an incomplete resource."
        )
        return {}

    # Layer 1: schema defaults.
    container: Dict[str, Any] = dict(CONTAINER_DEFAULTS)
    container["hostname"] = host.get("hostname") or name

    # Layer 2: per-hypervisor defaults (bridge/vlan from the node the container is on).
    node_defaults = _node_container_defaults(tf.get("node_name"), hardware_hosts or {})
    container.update(node_defaults)

    # Layer 3: explicit host-level overrides.
    for field in CONTAINER_PASSTHROUGH:
        if tf.get(field) is not None:
            container[field] = tf[field]

    container["mount_points"] = _normalise_mount_points(name, container.get("mount_points"), log)

    # Description / tags can also live at host level.
    if not container.get("description"):
        container["description"] = host.get("description") or ""
    if not container.get("tags"):
        container["tags"] = list(host.get("tags") or [])

    container["roles"] = _collect_roles(host)
    container["services"] = _collect_services(host)
    return container


def build_containers(config: Dict[str, Any], log: logging.Logger = _log) -> Dict[str, Any]:
    """Map hosts with terraform.is_managed into the container map."""
    containers: Dict[str, Any] = {}
    hardware_hosts = config.get("hardware_hosts") or {}
    for name, host in (config.get("hosts") or {}).items():
        if not isinstance(host, dict):
            continue
        tf = host.get("terraform")
        if not isinstance(tf, dict) or not _truthy(tf.get("is_managed")):
            continue
        obj = build_container(name, host, hardware_hosts, log)
        if obj:
            containers[name] = obj
    return containers


def build_terraform_state(config: Dict[str, Any], log: logging.Logger = _log) -> Dict[str, Any]:
    """Assemble the complete, secret-free Terraform state dict for one environment."""
    return {
        KEY_PROVIDERS: build_providers(config, log),
        KEY_CONTAINERS: build_containers(config, log),
    }
