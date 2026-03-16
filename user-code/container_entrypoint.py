"""Container entrypoint that repairs mounted volume ownership before exec."""

from __future__ import annotations

import os
import pwd
import sys
from pathlib import Path

DAGSTER_USER = "dagster"


def _chown_tree(path: Path, uid: int, gid: int) -> None:
    """Recursively assign ownership so Dagster can write to mounted volumes."""
    for root, dirnames, filenames in os.walk(path):
        os.chown(root, uid, gid)
        for dirname in dirnames:
            os.chown(Path(root, dirname), uid, gid)
        for filename in filenames:
            os.chown(Path(root, filename), uid, gid)


def main() -> None:
    """Ensure the IO directory is writable, then drop privileges."""
    if len(sys.argv) < 2:
        raise SystemExit("container entrypoint requires a command")

    command = sys.argv[1:]
    io_base_dir = Path(os.environ.get("DAGSTER_IO_MANAGER_BASE_DIR", "/opt/dagster/io"))

    if os.getuid() == 0:
        account = pwd.getpwnam(DAGSTER_USER)
        io_base_dir.mkdir(parents=True, exist_ok=True)
        _chown_tree(io_base_dir, account.pw_uid, account.pw_gid)
        os.environ["HOME"] = account.pw_dir
        os.initgroups(DAGSTER_USER, account.pw_gid)
        os.setgid(account.pw_gid)
        os.setuid(account.pw_uid)

    os.execvp(command[0], command)  # noqa: S606


if __name__ == "__main__":
    main()
