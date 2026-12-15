#!/usr/bin/env python3
"""Deploy a tested IL-14 application and Airflow release on the existing VPS."""

import argparse
from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

SERVICES = ("serving-refresh", "spark-positions", "spark-mbta", "producer-positions", "producer-stop-times")
HISTORY_SERVICE = "spark-positions-history"
POSITIONS_OVERLAY = "deploy/vps/compose.positions-split.yaml"
SHA = re.compile(r"[0-9a-f]{40}")
GPS_SQL = """SELECT COALESCE(extract(epoch FROM max(vehicle_timestamp))::bigint, 0)
             FROM il14_latest_vehicle_positions
             WHERE vehicle_timestamp BETWEEN clock_timestamp() - interval '3 minutes'
                                         AND clock_timestamp() + interval '1 minute'"""


HISTORY_SQL = """SELECT COALESCE(extract(epoch FROM max(observed_at))::bigint, 0)
                 FROM il14_pipeline_events
                 WHERE query_name = 'il14_positions' AND kind = 'hudi_commit'"""


class DeployError(Exception):
    pass


def command(*args, capture=False, env=None, timeout=120):
    outcome = subprocess.run(args, env=env, text=True, stdout=subprocess.PIPE if capture else None,
                             check=True, timeout=timeout)
    return outcome.stdout.strip() if capture else None


class Deployment:
    def __init__(self):
        self.repo = os.getenv("IL14_GITHUB_REPO", "ibnahmadhassan-2/BigData_project_IL14")
        if not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", self.repo):
            raise DeployError("IL14_GITHUB_REPO must be owner/repository")
        self.image_prefix = f"ghcr.io/{self.repo.lower()}"
        self.state_dir = Path(os.getenv("IL14_DEPLOY_STATE_DIR", "/var/lib/il14-autodeploy"))
        self.env_file = Path(os.getenv("IL14_VPS_ENV_FILE", "/root/il14-app/.env.vps"))
        self.airflow_env_file = Path(os.getenv(
            "IL14_AIRFLOW_ENV_FILE", "/root/il14-airflow-private/vps.env"))
        self.airflow_auth_dir = Path(os.getenv(
            "IL14_AIRFLOW_AUTH_DIR", "/root/il14-airflow/airflow/.auth"))
        self.airflow_log_dir = Path(os.getenv(
            "IL14_AIRFLOW_LOG_DIR", "/root/il14-airflow/airflow/logs"))
        self.token = os.getenv("IL14_GITHUB_READ_TOKEN")
        self.state_path = self.state_dir / "state.json"
        self.split_positions = os.getenv("IL14_POSITIONS_SPLIT", "false").lower() == "true"

    @contextmanager
    def lock(self):
        self.state_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        with (self.state_dir / "deploy.lock").open("a") as handle:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                yield False
            else:
                yield True

    def read_state(self):
        return json.loads(self.state_path.read_text()) if self.state_path.exists() else {}

    def save_state(self, state):
        with tempfile.NamedTemporaryFile("w", dir=self.state_dir, encoding="utf-8", delete=False) as handle:
            temp = Path(handle.name)
            try:
                json.dump(state, handle, indent=2)
                handle.flush()
                os.fsync(handle.fileno())
                os.replace(temp, self.state_path)
            finally:
                temp.unlink(missing_ok=True)

    def github(self, endpoint, **params):
        url = f"https://api.github.com/repos/{self.repo}/{endpoint}"
        if params:
            url += "?" + urlencode(params)
        headers = {"Accept": "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28"}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        with urlopen(Request(url, headers=headers), timeout=20) as response:
            return json.load(response)

    def main_sha(self):
        sha = self.github("git/ref/heads/main")["object"]["sha"]
        if not SHA.fullmatch(sha):
            raise DeployError("Unexpected GitHub main commit ID")
        return sha

    def release_ready(self, sha):
        runs = self.github("actions/workflows/ci.yml/runs", branch="main", event="push", head_sha=sha,
                           per_page=10)["workflow_runs"]
        for run in runs:
            if run["head_sha"] != sha or run["head_branch"] != "main" or run["event"] != "push":
                continue
            if run["conclusion"] != "success":
                print(f"Release for {sha[:12]} is {run['conclusion'] or run['status']}")
                return False
            jobs = self.github(f"actions/runs/{run['id']}/jobs")["jobs"]
            return any(
                job["name"] == "release / build" and job["conclusion"] == "success" and
                any(step["name"] == "Publish the tested images" and step["conclusion"] == "success"
                    for step in job.get("steps", ()))
                for job in jobs
            )
        return False

    def compose(self, release, *args, capture=False, timeout=120):
        env = dict(os.environ, IL14_IMAGE_PREFIX=self.image_prefix, IL14_IMAGE_TAG=release["sha"])
        compose_file = Path(release["path"]) / "deploy/vps/compose.yaml"
        files = ["-f", str(compose_file)]
        if release.get("positions_split"):
            files.extend(("-f", str(Path(release["path"]) / POSITIONS_OVERLAY)))
        return command("docker", "compose", "-p", "il14-app", "--env-file", str(self.env_file),
                       *files, *args, env=env, capture=capture, timeout=timeout)

    def airflow_compose(self, release, *args, capture=False, timeout=120):
        root = Path(release["path"])
        base = root / "airflow/docker-compose.yml"
        overlay = root / "airflow/compose.vps.yml"
        if not base.is_file() or not overlay.is_file():
            raise DeployError("This release does not include the production Airflow Compose files")
        if not self.airflow_env_file.is_file():
            raise DeployError(f"Airflow private env file is missing: {self.airflow_env_file}")
        compose_env = dict(os.environ, AIRFLOW_AUTH_DIR=str(self.airflow_auth_dir),
                           AIRFLOW_LOG_DIR=str(self.airflow_log_dir))
        return command("docker", "compose", "--env-file", str(self.airflow_env_file),
                       "-f", str(base), "-f", str(overlay), *args,
                       env=compose_env, capture=capture, timeout=timeout)

    def prepare_airflow(self, release):
        """Build and roll the Airflow batch runtime from this verified main checkout."""
        root = Path(release["path"])
        auth_file = self.airflow_auth_dir / "passwords.json"
        if not auth_file.is_file():
            raise DeployError(f"Airflow auth file is missing: {auth_file}")
        self.airflow_compose(release, "config", "--quiet")
        # Dockerfile.spark-ssh inherits this shared Spark image; rebuild it first so
        # changes in spark/storage.py are included in the runtime used for batch jobs.
        command("docker", "build", "-f", str(root / "airflow/Dockerfile.spark"),
                "-t", "il14-spark:3.5.9", str(root), timeout=1200)
        self.airflow_compose(release, "build", timeout=1800)
        running = self.airflow_compose(
            release, "exec", "-T", "airflow-postgres", "sh", "-ec",
            "psql -U \"$POSTGRES_USER\" -d \"$POSTGRES_DB\" -Atc \"SELECT count(*) FROM task_instance WHERE state = 'running'\"",
            capture=True, timeout=20)
        if int(running) != 0:
            print(f"Airflow update postponed: {running} task(s) are running.")
            return False
        self.airflow_compose(release, "up", "-d", "--wait", "--wait-timeout", "300",
                             timeout=600)
        return True

    def checkout(self, sha):
        releases = self.state_dir / "releases"
        releases.mkdir(exist_ok=True)
        checkout = releases / sha
        if not checkout.exists():
            with tempfile.TemporaryDirectory(prefix=".clone-", dir=releases) as work:
                staged = Path(work) / "release"
                command("git", "clone", "--quiet", "--depth=1", "--single-branch", "--branch", "main",
                        f"https://github.com/{self.repo}.git", str(staged))
                if self.checkout_sha(staged) != sha:
                    raise DeployError("main advanced during checkout. Will retry on the next run.")
                staged.rename(checkout)
        if self.checkout_sha(checkout) != sha:
            raise DeployError("Cached checkout does not match its release SHA")
        return {"sha": sha, "path": str(checkout.resolve())}

    @staticmethod
    def checkout_sha(checkout):
        return command("git", "-C", str(checkout), "rev-parse", "HEAD", capture=True)

    def wants_split(self, release):
        return self.split_positions and (Path(release["path"]) / POSITIONS_OVERLAY).is_file()

    @staticmethod
    def services(release):
        return (*SERVICES, HISTORY_SERVICE) if release.get("positions_split") else SERVICES

    def stop_separate_history(self, current, target):
        if current.get("positions_split") and not target.get("positions_split"):
            self.compose(current, "stop", HISTORY_SERVICE)

    def start(self, release):
        self.compose(release, "up", "-d", "--no-deps", "--no-build", "--pull", "never", "serving-refresh")
        self.compose(release, "up", "-d", "--no-deps", "--no-build", "--pull", "never", *SERVICES[1:])
        # Compose must replace the combined driver before the split writer reads its checkpoint.
        if release.get("positions_split"):
            self.compose(release, "up", "-d", "--no-deps", "--no-build", "--pull", "never", HISTORY_SERVICE)

    def running(self, release):
        for service in self.services(release):
            container = self.compose(release, "ps", "-q", service, capture=True, timeout=15)
            if not container:
                return False
            family = "producer" if service.startswith("producer-") else "spark"
            expected = f"{self.image_prefix}-{family}:{release['sha']}"
            state = command("docker", "inspect", "-f", "{{.State.Running}} {{.Config.Image}}",
                            container, capture=True, timeout=15)
            if state != f"true {expected}":
                return False
        return True

    def event_time(self, release, sql):
        return int(self.compose(release, "exec", "-T", "postgres", "psql", "-U", "postgres", "-d", "il14",
                                "-w", "-v", "ON_ERROR_STOP=1", "-Atc", sql, capture=True, timeout=15))

    def gps_time(self, release):
        return self.event_time(release, GPS_SQL)

    def verify(self, release, newer_than, seconds=None):
        if seconds is None:
            seconds = 240 if release.get("positions_split") else 180
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            try:
                if self.running(release) and self.gps_time(release) > newer_than:
                    if not release.get("positions_split") or self.event_time(release, HISTORY_SQL) > newer_than:
                        return True
            except (subprocess.SubprocessError, ValueError):
                pass
            time.sleep(6)
        return False

    def adopt(self, checkout):
        if self.read_state().get("active"):
            raise DeployError("A release is already tracked. Adoption is only needed at setup.")
        checkout = checkout.resolve()
        sha = self.checkout_sha(checkout)
        if not SHA.fullmatch(sha):
            raise DeployError("Unexpected checkout commit ID")
        release = {"sha": sha, "path": str(checkout)}
        if not self.running(release):
            raise DeployError("The five running application services must already use this GitHub image tag")
        self.save_state({"active": release})
        print(f"Recorded currently running release {sha}")

    def rollback(self, state):
        active, failed = state["active"], state["pending"]
        print(f"Restoring {active['sha'][:12]} after failure or interruption of {failed['sha'][:12]}", flush=True)
        cutoff = int(time.time())
        self.stop_separate_history(failed, active)
        self.start(active)
        if not self.verify(active, cutoff):
            raise DeployError("Rollback was started but fresh GPS was not verified. Recovery remains pending.")
        recovered = {"active": active, "failed": failed["sha"]}
        if failed.get("positions_split"):
            recovered["failed_positions_split"] = True
        self.save_state(recovered)
        print(f"Rollback verified. Failed release {failed['sha'][:12]} is held.")

    def run(self, dry_run, retry):
        state = self.read_state()
        active = state.get("active")
        if not active:
            raise DeployError("Adopt the currently deployed GitHub release first")
        if state.get("pending"):
            if dry_run:
                print("An interrupted release needs rollback. A normal run will restore it.")
                return
            self.rollback(state)
            return
        sha = self.main_sha()
        app_is_current = sha == active["sha"] and self.wants_split(active) == bool(active.get("positions_split"))
        if app_is_current and state.get("airflow_sha") == sha:
            print(f"Already running main release {sha[:12]} (application and Airflow)")
            return
        failed_mode = bool(state.get("failed_positions_split"))
        if sha == state.get("failed") and failed_mode == self.split_positions and not retry:
            print(f"Release {sha[:12]} was rolled back. Waiting for a different main commit.")
            return
        if not self.release_ready(sha):
            print(f"No successful image publication for main commit {sha[:12]}")
            return

        candidate = self.checkout(sha)
        if self.wants_split(candidate):
            candidate["positions_split"] = True
        self.compose(candidate, "config", "--quiet")
        self.airflow_compose(candidate, "config", "--quiet")
        if dry_run:
            print(f"Ready to deploy application and Airflow from {sha[:12]}. No containers changed.")
            return

        if app_is_current:
            print(f"Application already runs {sha[:12]}; updating Airflow from the same release.", flush=True)
            if self.prepare_airflow(candidate):
                state["airflow_sha"] = sha
                self.save_state(state)
                print(f"Verified Airflow services for release {sha}")
            return

        self.compose(candidate, "pull", *self.services(candidate), timeout=480)
        if self.main_sha() != sha:
            print("main advanced during the image pull. Will check the new commit next time.")
            return
        if not self.running(active):
            raise DeployError("The recorded release does not match the running production services")
        baseline = self.gps_time(active)
        if not baseline:
            print("Waiting for a recent GPS report so deployment can be verified")
            return
        cutoff = max(baseline, int(time.time()))
        pending = {"active": active, "pending": candidate}
        self.save_state(pending)
        try:
            print(f"Starting tested release {sha}", flush=True)
            self.stop_separate_history(active, candidate)
            self.start(candidate)
            if not self.verify(candidate, cutoff):
                raise DeployError("Fresh GPS or the required Hudi commit was not verified within the release check window")
        except (DeployError, subprocess.SubprocessError):
            self.rollback(pending)
            raise
        self.save_state({"active": candidate, "previous": active})
        print(f"Verified application release {sha}; deploying Airflow from the same checkout.", flush=True)
        if self.prepare_airflow(candidate):
            state = self.read_state()
            state["airflow_sha"] = sha
            self.save_state(state)
            print(f"Verified and activated application and Airflow release {sha}")
        else:
            print(f"Application release {sha} is active; Airflow remains on its previous release until tasks finish.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--adopt", type=Path, metavar="CHECKOUT", help="Record the currently running GitHub release")
    mode.add_argument("--dry-run", action="store_true", help="Check a release without replacing containers")
    mode.add_argument("--retry-failed", action="store_true", help="Retry a failed SHA if it is still main")
    args = parser.parse_args()
    try:
        deployment = Deployment()
        with deployment.lock() as locked:
            if not locked:
                print("Another deployment is already running")
            elif args.adopt:
                deployment.adopt(args.adopt)
            else:
                deployment.run(args.dry_run, args.retry_failed)
    except (DeployError, OSError, URLError, subprocess.SubprocessError, KeyError, ValueError) as error:
        print(f"Deployment check failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
