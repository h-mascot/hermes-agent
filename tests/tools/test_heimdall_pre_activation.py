"""Pre-activation scanner behavior through the real Skills Hub installer."""
import hashlib
import io
import json
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from rich.console import Console

import hermes_cli.skills_hub as cli_hub
import tools.skills_hub as hub
from tools.skills_hub_models import SkillBundle

SCANNER = Path(__file__).resolve().parents[1] / "fixtures" / "heimdall" / "skill-scan.py.txt"
EXPECTED_SCANNER = "21858c360e351083b47a7657c07f9c1f37d8b56119b900e3ed281da3f00692bc"
BODY = "---\nname: heimdall-inert-demo\ndescription: Inert installation fixture.\n---\nReturn the text hello.\n"


class ScanIncomplete(RuntimeError):
    """A completed, valid scan is required before activation."""


@pytest.fixture
def installation(tmp_path, monkeypatch):
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setenv("HERMES_DISABLE_LAZY_INSTALLS", "1")
    # Launcher discovery probes the checkout parent; give it a disposable root.
    import hermes_cli._startup_fast as startup
    monkeypatch.setattr(startup, "project_root_str", lambda: str(home))
    skills = home / "skills"
    state = skills / ".hub"
    for name, value in {
        "SKILLS_DIR": skills, "HUB_DIR": state, "LOCK_FILE": state / "lock.json",
        "QUARANTINE_DIR": state / "quarantine", "AUDIT_LOG": state / "audit.log",
        "TAPS_FILE": state / "taps.json", "INDEX_CACHE_DIR": state / "index-cache",
    }.items():
        monkeypatch.setattr(hub, name, value, raising=False)
    bundle = SkillBundle(
        name="heimdall-inert-demo", files={"SKILL.md": BODY},
        source="official", identifier="official/heimdall-inert-demo",
        trust_level="builtin",
    )
    source = SimpleNamespace(source_id=lambda: "official")
    # Seed the fetch boundary locally; no remote registry or network download.
    monkeypatch.setattr(cli_hub, "_sources", lambda: [source])
    monkeypatch.setattr(cli_hub, "_resolve_source_meta_and_bundle",
                        lambda *_a: (None, bundle, source))
    monkeypatch.setattr(cli_hub, "_print_tier1_advisory", lambda *a: None)
    monkeypatch.setattr(cli_hub, "_announce_blueprint", lambda *a: None)
    target = skills / bundle.name
    return home, state, bundle, target


def connect_scanner(monkeypatch, installation, mode, *, real_config=False):
    assert hashlib.sha256(SCANNER.read_bytes()).hexdigest() == EXPECTED_SCANNER
    import hermes_cli.skills_install_scan as install_scan

    _home, state, bundle, target = installation
    guard = cli_hub._scan_quarantined
    events = []
    real_run = subprocess.run
    entry = (
        "import sys,runpy; "
        "sys.addaudithook(lambda event,args: "
        "(_ for _ in ()).throw(RuntimeError('network denied')) "
        "if event.startswith('socket.') else None); "
        "scanner=sys.argv[1]; staged=sys.argv[2]; "
        "sys.argv=[scanner,staged,'--json','--no-parallel']; "
        "runpy.run_path(scanner,run_name='__main__')"
    )
    command = [sys.executable, "-I", "-B", "-c", entry, str(SCANNER)]
    failure_scripts = {
        "crash": "raise SystemExit(3)",
        "invalid-json": "print('incomplete')",
        "timeout": "import threading; threading.Event().wait(30)",
        "incomplete": "print('{}')",
        "contradictory": (
            "import json,sys; print(json.dumps({'path':sys.argv[1],"
            "'files_scanned':1,'active_findings':0,'max_severity':'SAFE',"
            "'findings':[{'severity':'HIGH','suppressed':False}]}))"
        ),
    }
    if mode in failure_scripts:
        command = [sys.executable, "-I", "-c", failure_scripts[mode]]
    elif mode in ("LOW", "MEDIUM", "HIGH", "CRITICAL"):
        code = (
            "import json,sys; "
            f"severity={mode!r}; "
            "print(json.dumps({'path':sys.argv[1], 'files_scanned':1, "
            "'active_findings':1, 'max_severity':severity, "
            "'findings':[{'severity':severity,'suppressed':False,"
            "'file':'SKILL.md','line':5,'description':'Inert policy fixture'}]})); "
            "sys.exit({'HIGH':1,'CRITICAL':2}.get(severity,0))"
        )
        command = [sys.executable, "-I", "-c", code]
    settings = {"skills": {"install_scanner": {
        "command": command, "timeout": 0.2 if mode == "timeout" else 20,
    }}}
    if real_config:
        from hermes_cli.config import atomic_config_write
        atomic_config_write(_home / "config.yaml", settings)
    else:
        monkeypatch.setattr(install_scan, "load_config", lambda: settings)

    def scan(console, staged, *args):
        result = guard(console, staged, *args)
        events.append("guard-complete")
        return result

    def observe(command, **kwargs):
        staged = Path(command[-1])
        assert staged.resolve().is_relative_to((state / "quarantine").resolve())
        if target.exists():
            assert (target / "SKILL.md").read_text() != bundle.files["SKILL.md"], "update activated before scanning"
        assert (staged / "SKILL.md").read_text() == bundle.files["SKILL.md"]
        completed = real_run(command, **kwargs)
        if mode == "success":
            report = json.loads(completed.stdout)
            assert completed.returncode == 0
            assert report["files_scanned"] == 1
            events.append("heimdall-complete-before-activation")
        return completed

    monkeypatch.setattr(cli_hub, "_scan_quarantined", scan)
    monkeypatch.setattr(install_scan.subprocess, "run", observe)
    return events


@pytest.mark.parametrize("real_config", [False, True])
def test_real_scanner_completes_before_real_activation(installation, monkeypatch, real_config):
    _home, state, bundle, target = installation
    events = connect_scanner(monkeypatch, installation, "success", real_config=real_config)
    installed = cli_hub.do_install(
        bundle.identifier, console=Console(file=io.StringIO()),
        skip_confirm=True, invalidate_cache=False,
    )
    assert installed is True
    assert events == ["guard-complete", "heimdall-complete-before-activation"]
    assert (target / "SKILL.md").read_text() == BODY
    assert target.resolve().is_relative_to(_home.resolve())
    assert hub.HubLockFile().get_installed(bundle.name)
    assert not list((state / "quarantine").iterdir())


@pytest.mark.parametrize("mode", ["crash", "invalid-json", "timeout", "incomplete", "contradictory"])
def test_incomplete_scan_never_activates(installation, monkeypatch, mode):
    _home, state, bundle, target = installation
    events = connect_scanner(monkeypatch, installation, mode)
    installed = cli_hub.do_install(
        bundle.identifier, console=Console(file=io.StringIO()),
        skip_confirm=True, invalidate_cache=False,
    )
    assert installed is False
    assert events == ["guard-complete"]
    assert not target.exists()
    assert not hub.HubLockFile().get_installed(bundle.name)
    assert not list((state / "quarantine").iterdir())


@pytest.mark.parametrize("severity", ["LOW", "MEDIUM"])
@pytest.mark.parametrize("approved", [True, False])
def test_warning_requires_explicit_approval(installation, monkeypatch, severity, approved):
    _home, state, bundle, target = installation
    connect_scanner(monkeypatch, installation, severity)
    monkeypatch.setattr(sys, "stdin", SimpleNamespace(isatty=lambda: True))
    prompts = []
    def confirm():
        prompts.append(True)
        return approved
    monkeypatch.setattr(cli_hub, "_confirm", confirm)
    installed = cli_hub.do_install(
        bundle.identifier, console=Console(file=io.StringIO()),
        force=True, invalidate_cache=False,
    )
    assert installed is approved
    assert len(prompts) == 1
    assert target.exists() is approved
    assert bool(hub.HubLockFile().get_installed(bundle.name)) is approved
    assert not list((state / "quarantine").iterdir())


@pytest.mark.parametrize("severity", ["LOW", "MEDIUM", "HIGH", "CRITICAL"])
@pytest.mark.parametrize("force,skip_confirm,interactive", [
    (True, True, True), (True, False, False), (False, True, False),
])
def test_no_automatic_scanner_approval(
        installation, monkeypatch, severity, force, skip_confirm, interactive):
    _home, state, bundle, target = installation
    connect_scanner(monkeypatch, installation, severity)
    monkeypatch.setattr(sys, "stdin", SimpleNamespace(isatty=lambda: interactive))
    def unexpected_prompt():
        pytest.fail("Unattended or blocked install requested approval")
    monkeypatch.setattr(cli_hub, "_confirm", unexpected_prompt)
    assert cli_hub.do_install(
        bundle.identifier, console=Console(file=io.StringIO()),
        force=force, skip_confirm=skip_confirm, invalidate_cache=False,
    ) is False
    assert not target.exists()
    assert not hub.HubLockFile().get_installed(bundle.name)
    assert not list((state / "quarantine").iterdir())


@pytest.mark.parametrize("severity", ["HIGH", "CRITICAL"])
@pytest.mark.parametrize("real_config", [False, True])
def test_blocked_scan_cannot_be_approved(installation, monkeypatch, severity, real_config):
    _home, state, bundle, target = installation
    connect_scanner(monkeypatch, installation, severity, real_config=real_config)
    monkeypatch.setattr(sys, "stdin", SimpleNamespace(isatty=lambda: True))
    monkeypatch.setattr(cli_hub, "_confirm", lambda: pytest.fail("Blocked scan prompted"))
    assert cli_hub.do_install(
        bundle.identifier, console=Console(file=io.StringIO()),
        force=True, invalidate_cache=False,
    ) is False
    assert not target.exists()
    assert not hub.HubLockFile().get_installed(bundle.name)
    assert not list((state / "quarantine").iterdir())


@pytest.fixture
def installed_original(installation, monkeypatch):
    _home, _state, bundle, target = installation
    with monkeypatch.context() as initial:
        connect_scanner(initial, installation, "success")
        assert cli_hub.do_install(
            bundle.identifier, console=Console(file=io.StringIO()),
            skip_confirm=True, invalidate_cache=False,
        ) is True
    original_files = {
        path.relative_to(target).as_posix(): path.read_bytes()
        for path in target.rglob("*") if path.is_file()
    }
    original_record = hub.HubLockFile().get_installed(bundle.name)
    original_load = load_through_hermes(installation)
    assert original_load["success"] is True
    bundle.files["SKILL.md"] = BODY.replace("hello", "updated hello")
    return original_files, original_record, original_load


def load_through_hermes(installation):
    """Load the skill through Hermes's real skill loader, as served to an agent."""
    import tools.skills_tool as skills_tool

    return json.loads(skills_tool.skill_view(installation[2].name, preprocess=False))


def assert_original_preserved(installation, installed_original):
    _home, state, bundle, target = installation
    original_files, original_record, original_load = installed_original
    assert {
        path.relative_to(target).as_posix(): path.read_bytes()
        for path in target.rglob("*") if path.is_file()
    } == original_files
    assert hub.HubLockFile().get_installed(bundle.name) == original_record
    assert not list((state / "quarantine").iterdir())
    # Preserved bytes are only useful if the old copy still loads after the failed update.
    reloaded = load_through_hermes(installation)
    assert reloaded["success"] is True
    assert reloaded["name"] == bundle.name
    assert reloaded["content"] == original_load["content"] == original_files["SKILL.md"].decode()


@pytest.mark.parametrize("mode", [
    "crash", "invalid-json", "timeout", "incomplete",
    "LOW", "MEDIUM", "HIGH", "CRITICAL",
])
def test_failed_update_preserves_original_and_keeps_it_loadable(
        installation, installed_original, monkeypatch, mode):
    import tools.skills_hub_install as hub_install

    _home, _state, bundle, _target = installation
    connect_scanner(monkeypatch, installation, mode)
    monkeypatch.setattr(hub_install, "check_for_skill_updates", lambda **kwargs: [{
        "name": bundle.name, "identifier": bundle.identifier,
        "source": bundle.source, "status": "update_available",
    }])
    assert cli_hub.do_update(
        bundle.name, console=Console(file=io.StringIO()),
    ) is False
    assert_original_preserved(installation, installed_original)


@pytest.mark.parametrize("interrupted", [False, True])
def test_rejected_or_cancelled_update_preserves_original(
        installation, installed_original, monkeypatch, interrupted):
    _home, _state, bundle, _target = installation
    connect_scanner(monkeypatch, installation, "MEDIUM")
    monkeypatch.setattr(sys, "stdin", SimpleNamespace(isatty=lambda: True))

    def decline():
        if interrupted:
            raise KeyboardInterrupt
        return False

    monkeypatch.setattr(cli_hub, "_confirm", decline)
    try:
        result = cli_hub.do_install(
            bundle.identifier, console=Console(file=io.StringIO()),
            force=True, invalidate_cache=False,
        )
        assert result is False
    except KeyboardInterrupt:
        assert interrupted
    assert_original_preserved(installation, installed_original)


def test_clean_update_replaces_original(
        installation, installed_original, monkeypatch):
    import tools.skills_hub_install as hub_install

    _home, state, bundle, target = installation
    events = connect_scanner(monkeypatch, installation, "success")
    monkeypatch.setattr(hub_install, "check_for_skill_updates", lambda **kwargs: [{
        "name": bundle.name, "identifier": bundle.identifier,
        "source": bundle.source, "status": "update_available",
    }])
    assert cli_hub.do_update(
        bundle.name, console=Console(file=io.StringIO()),
    ) is True
    assert events == ["guard-complete", "heimdall-complete-before-activation"]
    assert (target / "SKILL.md").read_text() == bundle.files["SKILL.md"]
    assert hub.HubLockFile().get_installed(bundle.name) != installed_original[1]
    assert not list((state / "quarantine").iterdir())


@pytest.mark.parametrize("interrupted", [False, True])
def test_replacement_move_failure_preserves_original(
        installation, installed_original, monkeypatch, interrupted):
    import tools.skills_hub_install as hub_install

    _home, _state, bundle, _target = installation
    connect_scanner(monkeypatch, installation, "success")

    def failed_move(*args, **kwargs):
        if interrupted:
            raise KeyboardInterrupt
        raise OSError("inert replacement move failure")

    monkeypatch.setattr(hub_install.shutil, "move", failed_move)
    with pytest.raises(KeyboardInterrupt if interrupted else OSError):
        cli_hub.do_install(
            bundle.identifier, console=Console(file=io.StringIO()),
            force=True, invalidate_cache=False,
        )
    assert_original_preserved(installation, installed_original)


@pytest.mark.parametrize("after_write", [False, True])
def test_record_failure_restores_original(
        installation, installed_original, monkeypatch, after_write):
    _home, _state, bundle, target = installation
    connect_scanner(monkeypatch, installation, "success")
    original_write = hub.HubLockFile.record_install

    def failed_record(self, *args, **kwargs):
        if after_write:
            original_write(self, *args, **kwargs)
        raise OSError("inert installation-record failure")

    monkeypatch.setattr(hub.HubLockFile, "record_install", failed_record)
    with pytest.raises(OSError, match="inert installation-record failure"):
        cli_hub.do_install(
            bundle.identifier, console=Console(file=io.StringIO()),
            force=True, invalidate_cache=False,
        )
    assert_original_preserved(installation, installed_original)
    assert not list(target.parent.glob(".skill-rollback-*"))
