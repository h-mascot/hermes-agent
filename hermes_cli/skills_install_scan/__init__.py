"""Configured local scanner gate for quarantined skill installations."""

import json
import math
import subprocess
from dataclasses import dataclass
from enum import Enum
from pathlib import Path

from hermes_cli.config import load_config
from tools.environments.local import build_subprocess_env


class InstallScanError(RuntimeError):
    """Installation cannot continue without a completed, valid scanner result."""


class InstallDecision(Enum):
    CLEAN = "clean"
    REVIEW = "review"
    BLOCK = "block"


@dataclass(frozen=True)
class InstallScanReport:
    decision: InstallDecision
    severity: str = "SAFE"
    active_findings: int = 0


def scan_before_install(staged: Path) -> InstallScanReport:
    """Run an opted-in scanner over staging; never execute downloaded skill code."""
    settings = load_config().get("skills", {}).get("install_scanner", {})
    if not isinstance(settings, dict):
        raise InstallScanError("Invalid install scanner configuration.")
    command = settings.get("command", [])
    if command == []:
        return InstallScanReport(InstallDecision.CLEAN)
    if (not isinstance(command, list) or not command
            or any(not isinstance(arg, str) or not arg or "\x00" in arg for arg in command)):
        raise InstallScanError("Install scanner command must be an argv list.")
    timeout = settings.get("timeout", 120)
    if (type(timeout) not in (int, float) or not math.isfinite(timeout)
            or not 0 < timeout <= 600):
        raise InstallScanError("Install scanner timeout must be between 0 and 600 seconds.")
    staged = staged.resolve()
    try:
        completed = subprocess.run(
            [*command, str(staged)], cwd=staged.parent,
            env=build_subprocess_env(), stdin=subprocess.DEVNULL,
            capture_output=True, text=True, encoding="utf-8",
            timeout=timeout, check=False,
        )
    except (OSError, subprocess.TimeoutExpired, UnicodeError) as exc:
        raise InstallScanError("Install scanner unavailable; retry after correcting the scanner.") from exc
    if completed.returncode not in (0, 1, 2):
        raise InstallScanError("Install scanner failed; correct the scanner and retry installation.")
    try:
        report = json.loads(completed.stdout)
    except (ValueError, UnicodeError) as exc:
        raise InstallScanError("Install scanner returned invalid JSON.") from exc
    if not isinstance(report, dict):
        raise InstallScanError("Install scanner returned an invalid report.")
    count = report.get("files_scanned")
    active = report.get("active_findings")
    severity = report.get("max_severity")
    levels = ("SAFE", "LOW", "MEDIUM", "HIGH", "CRITICAL")
    if (report.get("path") != str(staged) or type(count) is not int or count < 1
            or type(active) is not int or active < 0 or severity not in levels
            or not isinstance(report.get("findings"), list)):
        raise InstallScanError("Install scanner result is incomplete; correct the scanner and retry.")
    active_levels = []
    for finding in report["findings"]:
        if (not isinstance(finding, dict)
                or finding.get("severity") not in levels
                or type(finding.get("suppressed")) is not bool):
            raise InstallScanError("Install scanner returned an invalid finding.")
        if not finding["suppressed"]:
            if finding["severity"] == "SAFE":
                raise InstallScanError("Install scanner returned an invalid active finding.")
            active_levels.append(finding["severity"])
    observed_severity = max(active_levels, key=levels.index, default="SAFE")
    if active != len(active_levels) or severity != observed_severity:
        raise InstallScanError("Install scanner summary contradicts its individual findings.")
    expected_exit = {"SAFE": 0, "LOW": 0, "MEDIUM": 0, "HIGH": 1, "CRITICAL": 2}
    if completed.returncode != expected_exit[severity] or (active == 0) != (severity == "SAFE"):
        raise InstallScanError("Install scanner report contradicts its exit status or findings.")
    decision = (InstallDecision.CLEAN if severity == "SAFE" else
                InstallDecision.BLOCK if severity in ("HIGH", "CRITICAL") else InstallDecision.REVIEW)
    return InstallScanReport(decision, severity, active)
