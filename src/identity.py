"""Fingerprint the deployed source files at the beginning of each job.

Sort relative paths by UTF-8 bytes. Hash each file and then the concatenation of the
SHA-256 lines, using forward slashes and two spaces before the path. See README.md
for the equivalent shell command. This identifies code, not the contents of a table."""

from __future__ import annotations

import hashlib
import os

DIRECTORIES = ("analysis", "config", "src", "tests", "validation")
EXTENSIONS = (".py", ".sql", ".json")
ROOT_FILES = ("databricks.yml",)


def source_files(root: str) -> list[str]:
    paths = [name for name in ROOT_FILES if os.path.isfile(os.path.join(root, name))]
    for directory in DIRECTORIES:
        for folder, _, names in os.walk(os.path.join(root, directory)):
            paths += [
                os.path.relpath(os.path.join(folder, n), root).replace(os.sep, "/")
                for n in names
                if n.endswith(EXTENSIONS)
            ]
    return sorted(paths, key=lambda c: c.encode("utf-8"))


def code_identity(root: str) -> dict:
    rows = []
    for path in source_files(root):
        with open(os.path.join(root, path), "rb") as fh:
            rows.append(f"{hashlib.sha256(fh.read()).hexdigest()}  {path}\n")
    return {"sha256": hashlib.sha256("".join(rows).encode("utf-8")).hexdigest(), "files": len(rows)}


def print_code_identity(root: str) -> dict:
    identity = code_identity(root)
    print(f"code identity: sha256={identity['sha256']} files={identity['files']}", flush=True)
    return identity
