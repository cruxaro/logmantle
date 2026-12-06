"""Check reachable and staged Git blobs without printing candidate secret text."""

import pathlib
import re
import subprocess
import sys


def git(*args, data=None):
    return subprocess.run(
        ["git", *args], input=data, stdout=subprocess.PIPE, check=True
    ).stdout


def main():
    objects = {}
    for line in git("rev-list", "--objects", "--all").splitlines():
        oid, _, name = line.partition(b" ")
        objects[oid] = name
    for line in git("ls-files", "-s", "-z").split(b"\0"):
        if not line:
            continue
        meta, name = line.split(b"\t", 1)
        _, oid, _ = meta.split()
        objects[oid] = name

    signatures = re.compile(
        rb"^-----BEGIN (?:[A-Z0-9]+ )*PRIVATE KEY-----|"
        rb"gh[pousr]_[A-Za-z0-9]{30,}|github_pat_[A-Za-z0-9_]{30,}|"
        rb"AKIA[A-Z0-9]{16}",
        re.MULTILINE,
    )
    checked = 0
    failures = []
    descriptor = git(
        "cat-file", "--batch-check=%(objectname) %(objecttype) %(objectsize)",
        data=b"\n".join(objects) + b"\n",
    )
    for row in descriptor.splitlines():
        oid, kind, size = row.split()
        if kind != b"blob":
            continue
        checked += 1
        name = pathlib.PurePosixPath(objects[oid].decode(errors="replace")).name
        suspicious_name = (
            name.endswith((".key", ".p12", ".pfx"))
            or name in {"id_rsa", "id_ed25519", ".env"}
        )
        if suspicious_name or int(size) > 32 << 20:
            failures.append((oid.decode(), name))
            continue
        content = git("cat-file", "blob", oid.decode())
        if signatures.search(content):
            failures.append((oid.decode(), name))
    print(f"Checked {checked} reachable or staged blobs. Candidates: {len(failures)}.")
    for oid, name in failures:
        print(f"{oid} {name}")
    return int(bool(failures))


if __name__ == "__main__":
    sys.exit(main())
