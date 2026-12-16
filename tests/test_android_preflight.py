"""The host-side preflight never issues mutating ADB commands or emits raw output."""

import importlib.util
import subprocess
from pathlib import Path
from unittest.mock import patch

import pytest

_SPEC = importlib.util.spec_from_file_location(
    "android_preflight",
    Path(__file__).resolve().parents[1] / "tools/android_preflight.py",
)
assert _SPEC is not None and _SPEC.loader is not None
preflight = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(preflight)


def _response(out: str, code: int = 0):
    return subprocess.CompletedProcess([], code, out, "private stderr")


def test_preflight_reports_versions_not_serial_or_raw_package_dump():
    replies = [
        _response("device\n"),
        _response("36\n"),
        _response(
            "  Package [example.test] (a1b2):\n    versionCode=123 minSdk=24\n"
            "    versionName=2.2.0\n"
            "    User 0: ceDataInode=110533 installed=true hidden=false"
            " suspended=false distractionFlags=0 stopped=false"
            " notLaunched=false enabled=0 instant=false virtual=false\n"
            "    private field\n"
        ),
    ]
    with patch.object(preflight.subprocess, "run", side_effect=replies) as run:
        assert preflight.inspect_android("adb", "private-serial", "example.test") == {
            "android_sdk": "36",
            "package": "example.test",
            "version_name": "2.2.0",
            "version_code": "123",
        }
        assert [call.args[0] for call in run.call_args_list] == [
            ["adb", "-s", "private-serial", "get-state"],
            ["adb", "-s", "private-serial", "shell", "getprop", "ro.build.version.sdk"],
            [
                "adb",
                "-s",
                "private-serial",
                "shell",
                "dumpsys",
                "package",
                "example.test",
            ],
        ]
        assert all(call.kwargs["timeout"] == 10 for call in run.call_args_list)


@pytest.mark.parametrize(
    "reply", [_response("unauthorized"), _response("private output", 1)]
)
def test_unavailable_device_stops_without_package_query(reply):
    with patch.object(preflight.subprocess, "run", return_value=reply) as run:
        with pytest.raises(preflight.PreflightError) as exc:
            preflight.inspect_android("adb", "private-serial", "example.test")
        assert "private" not in str(exc.value)
        assert run.call_count == 1


def test_invalid_package_never_runs_adb():
    with patch.object(preflight.subprocess, "run") as run:
        with pytest.raises(preflight.PreflightError):
            preflight.inspect_android("adb", "phone", "example.test;reboot")
        run.assert_not_called()


def test_timeout_does_not_expose_command_arguments():
    with patch.object(
        preflight.subprocess,
        "run",
        side_effect=subprocess.TimeoutExpired(["private-serial"], 10),
    ):
        with pytest.raises(preflight.PreflightError, match="timed out") as exc:
            preflight.inspect_android("adb", "private-serial", "example.test")
        assert "private-serial" not in str(exc.value)


@pytest.mark.parametrize(
    "dump",
    [
        "No packages found",
        "Package [example.test] (a):\n versionName=2\n versionName=3\n versionCode=4\n",
    ],
)
def test_missing_or_ambiguous_version_is_not_success(dump):
    with patch.object(
        preflight.subprocess,
        "run",
        side_effect=[_response("device"), _response("36"), _response(dump)],
    ):
        with pytest.raises(preflight.PreflightError):
            preflight.inspect_android("adb", "phone", "example.test")


@pytest.mark.parametrize(
    "user_lines",
    [
        "    User 0: ceDataInode=110533 installed=false hidden=false\n"
        "    private field\n",
        "    private field\n",
    ],
)
def test_uninstalled_retained_record_is_rejected(user_lines):
    dump = (
        "  Package [example.test] (a1b2):\n    versionCode=123 minSdk=24\n"
        "    versionName=2.2.0\n" + user_lines
    )
    with patch.object(
        preflight.subprocess,
        "run",
        side_effect=[_response("device"), _response("36"), _response(dump)],
    ):
        with pytest.raises(preflight.PreflightError, match="not installed") as exc:
            preflight.inspect_android("adb", "phone", "example.test")
        assert "private" not in str(exc.value)


def test_one_installed_user_is_enough_when_other_users_are_uninstalled():
    dump = (
        "  Package [example.test] (a1b2):\n    versionCode=123 minSdk=24\n"
        "    versionName=2.2.0\n"
        "    User 0: ceDataInode=110533 installed=false hidden=false\n"
        "    User 10: ceDataInode=42 installed=true hidden=false suspended=false\n"
    )
    with patch.object(
        preflight.subprocess,
        "run",
        side_effect=[_response("device"), _response("36"), _response(dump)],
    ):
        assert preflight.inspect_android("adb", "phone", "example.test") == {
            "android_sdk": "36",
            "package": "example.test",
            "version_name": "2.2.0",
            "version_code": "123",
        }
