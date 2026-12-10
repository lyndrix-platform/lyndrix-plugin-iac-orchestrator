#!/usr/bin/env python3
"""Refuse access details in the agent skills of this public repository.

Scans the tracked files under ``.claude/`` for private addresses, internal host
names, SSH targets and key paths. Run by CI and, if installed, by pre-commit.
Findings are reported as file, line and kind; the matched text is not printed.
"""

from __future__ import annotations

import re
import subprocess
import sys

PATTERNS = {
    "private IP address": r"\b(?:10|192\.168|172\.(?:1[6-9]|2\d|3[01]))(?:\.\d{1,3}){2,3}\b",
    "internal host name": r"\b[a-z0-9-]+(?:\.[a-z0-9-]+)*\.(?:int|lan|internal|home\.arpa)\b",
    "SSH target": r"\bssh\s+(?:-\S+\s+(?:\S+\s+)?)*[a-z_][a-z0-9_-]*@[A-Za-z0-9.-]+",
    "SSH key path": r"(?:~|/home/[a-z0-9_-]+|/root)/\.ssh/[A-Za-z0-9_.-]+",
}


def tracked() -> list[str]:
    return subprocess.check_output(["git", "ls-files", "-z", "--", ".claude"], text=True).split("\0")[:-1]


def main() -> int:
    findings = []
    for path in tracked():
        try:
            with open(path, encoding="utf-8") as handle:
                lines = handle.read().splitlines()
        except (UnicodeDecodeError, FileNotFoundError):
            continue
        for number, line in enumerate(lines, 1):
            findings += [f"{path}:{number}: {kind}" for kind, pattern in PATTERNS.items() if re.search(pattern, line)]
    for finding in findings:
        print(finding)
    if findings:
        print("Access details do not belong in a public repository: use CHANGE_ME and point to the controller repository.")
    return 1 if findings else 0


if __name__ == "__main__":
    sys.exit(main())
