"""Exercise release gating and rollback without touching a VPS."""
import importlib.util
from pathlib import Path
import subprocess
from unittest.mock import Mock

import pytest

MODULE_PATH = Path(__file__).resolve().parents[2] / "deploy/vps/automation/deploy.py"
SPEC = importlib.util.spec_from_file_location("vps_autodeploy", MODULE_PATH)
deploy = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(deploy)

OLD = {"sha": "a" * 40, "path": "/old"}
NEW = {"sha": "b" * 40, "path": "/new"}


@pytest.fixture
def runtime(tmp_path, monkeypatch):
    monkeypatch.setenv("IL14_DEPLOY_STATE_DIR", str(tmp_path))
    app = deploy.Deployment()
    app.save_state({"active": OLD})
    app.main_sha = Mock(return_value=NEW["sha"])
    app.release_ready = Mock(return_value=True)
    app.checkout = Mock(return_value=NEW)
    app.compose = Mock()
    app.running = Mock(return_value=True)
    app.gps_time = Mock(return_value=1000)
    app.start = Mock()
    app.verify = Mock(return_value=True)
    return app


def test_build_without_publish_cannot_deploy(tmp_path, monkeypatch):
    monkeypatch.setenv("IL14_DEPLOY_STATE_DIR", str(tmp_path))
    app = deploy.Deployment()
    run = {"id": 8, "head_sha": NEW["sha"], "head_branch": "main", "event": "push", "conclusion": "success"}
    job = {"name": "release / build", "conclusion": "success",
           "steps": [{"name": "Publish the tested images", "conclusion": "skipped"}]}
    app.github = Mock(side_effect=[{"workflow_runs": [run]}, {"jobs": [job]}])
    assert not app.release_ready(NEW["sha"])


def test_waits_for_successful_release(runtime):
    runtime.release_ready.return_value = False
    runtime.run(dry_run=False, retry=False)
    runtime.checkout.assert_not_called()
    runtime.start.assert_not_called()


def test_pull_failure_leaves_production_in_place(runtime):
    def compose(_, action, *args, **kwargs):
        if action == "pull":
            raise subprocess.CalledProcessError(1, "docker compose pull")

    runtime.compose.side_effect = compose
    with pytest.raises(subprocess.CalledProcessError):
        runtime.run(dry_run=False, retry=False)
    runtime.start.assert_not_called()
    assert runtime.read_state() == {"active": OLD}


def test_main_advances_during_pull(runtime):
    runtime.main_sha.side_effect = [NEW["sha"], "c" * 40]
    runtime.run(dry_run=False, retry=False)
    runtime.start.assert_not_called()
    assert runtime.read_state() == {"active": OLD}


def test_promotes_only_after_live_verification(runtime):
    runtime.run(dry_run=False, retry=False)
    runtime.start.assert_called_once_with(NEW)
    assert runtime.verify.call_args.args[1] >= 1000
    assert runtime.read_state() == {"active": NEW, "previous": OLD}
    runtime.start.reset_mock()
    runtime.run(dry_run=False, retry=False)
    runtime.start.assert_not_called()


def test_rolls_back_and_holds_failed_release(runtime):
    runtime.verify.side_effect = [False, True]
    with pytest.raises(deploy.DeployError, match="Fresh GPS"):
        runtime.run(dry_run=False, retry=False)
    assert [call.args[0] for call in runtime.start.call_args_list] == [NEW, OLD]
    assert runtime.read_state() == {"active": OLD, "failed": NEW["sha"]}
    runtime.start.reset_mock()
    runtime.run(dry_run=False, retry=False)
    runtime.start.assert_not_called()


def test_resumes_rollback_after_interruption(runtime):
    runtime.save_state({"active": OLD, "pending": NEW})
    runtime.run(dry_run=False, retry=False)
    runtime.start.assert_called_once_with(OLD)
    runtime.main_sha.assert_not_called()
    assert runtime.read_state() == {"active": OLD, "failed": NEW["sha"]}


def test_failed_rollback_preserves_recovery_state(runtime):
    pending = {"active": OLD, "pending": NEW}
    runtime.save_state(pending)
    runtime.verify.return_value = False
    with pytest.raises(deploy.DeployError, match="Recovery remains pending"):
        runtime.run(dry_run=False, retry=False)
    assert runtime.read_state() == pending


def test_starts_split_history_after_replacing_combined_driver(tmp_path, monkeypatch):
    monkeypatch.setenv("IL14_DEPLOY_STATE_DIR", str(tmp_path))
    app = deploy.Deployment()
    app.compose = Mock()
    release = dict(NEW, positions_split=True)
    app.start(release)
    assert "spark-positions" in app.compose.call_args_list[1].args
    assert app.compose.call_args_list[2].args[-1] == deploy.HISTORY_SERVICE


def test_stops_split_history_before_combined_rollback(runtime):
    failed = dict(NEW, positions_split=True)
    pending = {"active": OLD, "pending": failed}
    order = Mock()
    order.attach_mock(runtime.compose, "compose")
    order.attach_mock(runtime.start, "start")
    runtime.rollback(pending)
    assert order.method_calls[0].args == (failed, "stop", deploy.HISTORY_SERVICE)
    assert order.method_calls[1].args == (OLD,)
    assert runtime.read_state()["failed_positions_split"] is True


def test_split_verification_needs_fresh_hudi_and_gps(tmp_path, monkeypatch):
    monkeypatch.setenv("IL14_DEPLOY_STATE_DIR", str(tmp_path))
    app = deploy.Deployment()
    app.running = Mock(return_value=True)
    app.gps_time = Mock(return_value=200)
    app.event_time = Mock(side_effect=[90, 201])
    monkeypatch.setattr(deploy.time, "sleep", lambda *_: None)
    assert app.verify(dict(NEW, positions_split=True), 100, seconds=1)
    assert app.event_time.call_count == 2


def test_current_release_can_enable_split(runtime, tmp_path):
    overlay = tmp_path / deploy.POSITIONS_OVERLAY
    overlay.parent.mkdir(parents=True)
    overlay.touch()
    active = dict(OLD, path=str(tmp_path))
    runtime.save_state({"active": active})
    runtime.main_sha.return_value = OLD["sha"]
    runtime.checkout.return_value = active.copy()
    runtime.split_positions = True
    runtime.run(dry_run=False, retry=False)
    assert runtime.read_state()["active"]["positions_split"] is True
