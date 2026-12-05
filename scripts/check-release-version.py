#!/usr/bin/env python3
"""Print the workspace version after checking the published install references."""

import argparse
import re
import sys
import tomllib
from pathlib import Path


def check(root: Path) -> str:
    with (root / "Cargo.toml").open("rb") as cargo:
        version = tomllib.load(cargo)["workspace"]["package"]["version"]
    if not re.fullmatch(r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)", version):
        raise ValueError("Cargo.toml must define a stable MAJOR.MINOR.PATCH workspace version.")

    compose = (root / "compose.yaml").read_text(encoding="utf-8")
    images = re.findall(r"^\s*image:\s*\$\{ASRV_IMAGE:-([^{}]+)\}\s*$", compose, re.MULTILINE)
    expected_image = f"ghcr.io/staixbwlb/agent-server:{version}"
    if images != [expected_image]:
        raise ValueError(f"compose.yaml must default ASRV_IMAGE to {expected_image}.")

    readme = (root / "README.md").read_text(encoding="utf-8")
    statuses = re.findall(r"^Status: `([^`]+)`", readme, re.MULTILINE)
    if statuses != [version]:
        raise ValueError(f"README.md status must name workspace version {version}.")
    return version


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("checkout", type=Path, nargs="?", default=Path("."))
    args = parser.parse_args()
    try:
        print(check(args.checkout))
    except (OSError, ValueError, TypeError, KeyError) as error:
        print(error, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
