#!/usr/bin/env python3
"""Upload an existing SSH public key to all CS425/CS511 nodes."""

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
    "fa26-cs511-8810.cs.illinois.edu",
]


def find_public_key() -> Path:
    candidates = [
        Path.home() / ".ssh/id_ed25519.pub",
        Path.home() / ".ssh/id_rsa.pub",
        Path.home() / ".ssh/id_ecdsa.pub",
    ]
    for key_path in candidates:
        if key_path.is_file():
            return key_path
    raise FileNotFoundError(
        "No SSH public key found. Create one with: ssh-keygen -t ed25519"
    )


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("username", help="Username on the Illinois hosts")
    parser.add_argument(
        "--key",
        type=Path,
        help="Public key to upload (defaults to the first existing standard key)",
    )
    args = parser.parse_args()

    if shutil.which("ssh-copy-id") is None:
        print("Error: ssh-copy-id is not installed or not on PATH.", file=sys.stderr)
        return 1

    try:
        key_path = args.key.expanduser() if args.key else find_public_key()
    except FileNotFoundError as error:
        print(f"Error: {error}", file=sys.stderr)
        return 1

    if not key_path.is_file():
        print(f"Error: public key does not exist: {key_path}", file=sys.stderr)
        return 1

    print(f"Using public key: {key_path}")
    print("You may be prompted for your cluster password for each host.")

    failed_hosts = []
    for host in HOSTS:
        target = f"{args.username}@{host}"
        print(f"\nUploading key to {target}...")
        result = subprocess.run(
            [
                "ssh-copy-id",
                "-i",
                str(key_path),
                "-o",
                "ConnectTimeout=10",
                target,
            ],
            check=False,
        )
        if result.returncode != 0:
            failed_hosts.append(host)
            print(f"Failed: {host}")

    if failed_hosts:
        print("\nThe following hosts failed:")
        print("\n".join(f"  {host}" for host in failed_hosts))
        return 1

    print("\nSSH key uploaded to all hosts.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
