#!/usr/bin/env python3
"""Sync the local MP4 source tree to all CS425/CS511 nodes."""

from pathlib import Path
import argparse
import shutil
import subprocess
import sys


HOSTS = [
    "fa26-cs425-8801.cs.illinois.edu",
    "fa26-cs425-8802.cs.illinois.edu",
    "fa26-cs425-8803.cs.illinois.edu",
    "fa26-cs425-8804.cs.illinois.edu",
    "fa26-cs425-8805.cs.illinois.edu",
    "fa26-cs425-8806.cs.illinois.edu",
    "fa26-cs425-8807.cs.illinois.edu",
    "fa26-cs425-8808.cs.illinois.edu",
    "fa26-cs425-8809.cs.illinois.edu",
    "fa26-cs425-8810.cs.illinois.edu",
]

EXCLUDES = [
    "--exclude",
    ".git/",
    "--exclude",
    "__pycache__/",
    "--exclude",
    "/bin/",
    "--exclude",
    "/logs/",
    "--exclude",
    "/task_logs/",
    "--exclude",
    "/leader",
    "--exclude",
    "/worker",
    "--exclude",
    "/DKVS/mp3",
]


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Deploy local MP4 source files to all Illinois nodes."
    )
    parser.add_argument("username", help="Username on the Illinois hosts")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Show what would be copied without changing remote files",
    )
    parser.add_argument(
        "--delete",
        action="store_true",
        help="Delete remote files not present locally (use with care)",
    )
    args = parser.parse_args()

    for command in ("rsync", "ssh"):
        if shutil.which(command) is None:
            print(f"Error: {command} is not installed or not on PATH.", file=sys.stderr)
            return 1

    source = Path(__file__).resolve().parent.parent
    remote_path = f"{args.username}@{{host}}:~/DistSystems/rainstorm-streaming/"
    rsync_options = [
        "-az",
        "--human-readable",
        "--stats",
    ]
    if args.dry_run:
        rsync_options.append("--dry-run")
    if args.delete:
        rsync_options.append("--delete")

    failed_hosts = []
    for host in HOSTS:
        target = remote_path.format(host=host)
        command = [
            "rsync",
            *rsync_options,
            *EXCLUDES,
            "-e",
            "ssh -o ConnectTimeout=10",
            f"{source}/",
            target,
        ]
        print(f"\nDeploying to {target}...")
        result = subprocess.run(command, check=False)
        if result.returncode != 0:
            failed_hosts.append(host)
            print(f"Failed: {host}", file=sys.stderr)

    if failed_hosts:
        print("\nDeployment failed for:", file=sys.stderr)
        print("\n".join(f"  {host}" for host in failed_hosts), file=sys.stderr)
        return 1

    action = "would be deployed" if args.dry_run else "deployed"
    print(f"\nMP4 source {action} to all hosts.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
