#!/usr/bin/env python3
"""Fail if the committed protobuf bindings do not match a fresh generation."""

from __future__ import annotations

import filecmp
import os
import shutil
import subprocess
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
COMMITTED = os.path.join(ROOT, "packages", "contracts", "gen")


def tree(root: str) -> dict[str, str]:
    files: dict[str, str] = {}
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = [name for name in dirnames if name != "__pycache__"]
        for name in filenames:
            if name.endswith(".pyc"):
                continue
            path = os.path.join(dirpath, name)
            files[os.path.relpath(path, root)] = path
    return files


def main() -> int:
    tmp = tempfile.mkdtemp(prefix="proto-drift-")
    try:
        env = dict(os.environ, GEN_ROOT=tmp)
        subprocess.run(
            ["bash", os.path.join(ROOT, "scripts", "codegen.sh")],
            check=True,
            env=env,
            cwd=ROOT,
        )
        generated = tree(tmp)
        committed = tree(COMMITTED)

        missing = sorted(set(committed) - set(generated))
        extra = sorted(set(generated) - set(committed))
        changed = [
            rel
            for rel in sorted(set(generated) & set(committed))
            if not filecmp.cmp(generated[rel], committed[rel], shallow=False)
        ]

        if missing or extra or changed:
            if missing:
                print("missing after generation (committed but not regenerated):")
                for rel in missing:
                    print(f"  {rel}")
            if extra:
                print("not committed (regenerated but absent from git):")
                for rel in extra:
                    print(f"  {rel}")
            for rel in changed:
                print(f"--- diff {rel} (committed vs generated) ---")
                diff = subprocess.run(
                    ["diff", "-u", committed[rel], generated[rel]],
                    capture_output=True,
                    text=True,
                )
                print(diff.stdout[:4000])
            print(
                "error: generated bindings are stale; run 'make tools && make proto' "
                "and commit packages/contracts/gen/.",
                file=sys.stderr,
            )
            return 1

        print(f"generated bindings up to date ({len(committed)} files)")
        return 0
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
