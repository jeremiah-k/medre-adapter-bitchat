"""Read-only, explicitly selected Android endpoint preflight for the LitChat lab."""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys

_PACKAGE = re.compile(r"[A-Za-z][A-Za-z0-9_]*(?:\.[A-Za-z][A-Za-z0-9_]*)+")
_SERIAL = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:\[\]-]{0,255}")
_VERSION = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.+ -]{0,127}")
_TIMEOUT = 10


class PreflightError(RuntimeError):
    """A safe, content-free diagnostic."""


def _read(adb: str, serial: str, label: str, *args: str) -> str:
    try:
        result = subprocess.run(
            [adb, "-s", serial, *args],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=_TIMEOUT,
            check=False,
        )
    except FileNotFoundError:
        raise PreflightError("ADB executable unavailable") from None
    except (OSError, subprocess.TimeoutExpired):
        raise PreflightError(f"ADB {label} unavailable or timed out") from None
    if result.returncode != 0:
        raise PreflightError(f"ADB {label} failed; check the selected device locally")
    return result.stdout


def inspect_android(adb: str, serial: str, package: str) -> dict[str, str]:
    if _SERIAL.fullmatch(serial) is None or _PACKAGE.fullmatch(package) is None:
        raise PreflightError("Invalid device selector or package name")
    if _read(adb, serial, "connection", "get-state").strip() != "device":
        raise PreflightError("Selected device is not authorized and online")
    sdk = _read(
        adb, serial, "SDK query", "shell", "getprop", "ro.build.version.sdk"
    ).strip()
    if re.fullmatch(r"[1-9][0-9]{0,2}", sdk) is None:
        raise PreflightError("Android SDK version unavailable")
    metadata = _read(
        adb, serial, "package query", "shell", "dumpsys", "package", package
    )
    if (
        re.search(rf"^\s*Package \[{re.escape(package)}\] \(", metadata, re.MULTILINE)
        is None
    ):
        raise PreflightError("Selected package not found")
    names = set(re.findall(r"^\s*versionName=(.*)$", metadata, re.MULTILINE))
    codes = set(re.findall(r"^\s*versionCode=([0-9]+)(?:\s|$)", metadata, re.MULTILINE))
    if len(names) != 1 or len(codes) != 1:
        raise PreflightError("Package version unavailable or ambiguous")
    name, code = names.pop(), codes.pop()
    if _VERSION.fullmatch(name) is None or len(code) > 20:
        raise PreflightError("Package version has an unsupported format")
    users = re.findall(r"^[ \t]*User \d+:[ \t]+(.*)$", metadata, re.MULTILINE)
    if not any(re.search(r"\binstalled=true\b", state) for state in users):
        raise PreflightError("Selected package is not installed for any user")
    return {
        "android_sdk": sdk,
        "package": package,
        "version_name": name,
        "version_code": code,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--serial", required=True, help="owner-selected ADB device")
    parser.add_argument(
        "--package", required=True, help="installed reference client package"
    )
    parser.add_argument("--adb", default="adb", help="ADB executable")
    args = parser.parse_args()
    try:
        print(
            json.dumps(
                inspect_android(args.adb, args.serial, args.package), sort_keys=True
            )
        )
    except PreflightError as exc:
        print(str(exc), file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
