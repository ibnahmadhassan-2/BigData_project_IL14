#!/usr/bin/env python3
"""Update the existing tracker from the active, verified application release."""

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from urllib.request import urlopen


def command(*args, env=None, capture=False, timeout=120):
    result = subprocess.run(
        args, env=env, check=True, text=True,
        stdout=subprocess.PIPE if capture else None, timeout=timeout,
    )
    return result.stdout.strip() if capture else None


class TrackerDeployment:
    def __init__(self):
        self.root = Path(os.environ["TRACKER_DEPLOY_DIR"]).resolve()
        self.pipeline_state = Path(os.getenv("IL14_DEPLOY_STATE_DIR", "/var/lib/il14-autodeploy"))
        self.state_file = self.root / ".tracker-release.json"
        repo = os.getenv("IL14_GITHUB_REPO", "ibnahmadhassan-2/BigData_project_IL14").lower()
        self.prefix = f"ghcr.io/{repo}"
        self.image_repo = self.prefix + "-tracker:"
        self.runtime_files = (self.root / ".env", self.root / "deploy/wseq20.env")

    def read(self):
        return json.loads(self.state_file.read_text()) if self.state_file.exists() else {}

    def save(self, state):
        pending_file = self.state_file.with_suffix(".tmp")
        pending_file.write_text(json.dumps(state), encoding="utf-8")
        pending_file.replace(self.state_file)

    def compose(self, web, overlay, image, *args):
        tag = image[len(self.image_repo):] if image.startswith(self.image_repo) else ""
        env = dict(os.environ, IL14_IMAGE_PREFIX=self.prefix, IL14_IMAGE_TAG=tag)
        files = [str(web / file) for file in ("compose.yaml", "compose.vps.yaml")]
        if overlay:
            files.append(str(overlay))
        env_files = [arg for path in self.runtime_files for arg in ("--env-file", str(path))]
        compose_files = [arg for path in files for arg in ("-f", path)]
        command("docker", "compose", "-p", "il14-tracker", "--project-directory", str(self.root),
                *env_files, *compose_files, *args, env=env, timeout=300)

    def switch(self, web, overlay, image):
        self.compose(web, overlay, image, "up", "-d", "--no-deps", "--no-build", "--pull", "never",
                     "--wait", "--wait-timeout", "75", "tracker")
        self.verify()

    @staticmethod
    def container():
        return json.loads(command("docker", "inspect", "il14-tracker-tracker-1", capture=True, timeout=20))[0]

    def verify(self):
        bindings = self.container()["NetworkSettings"]["Ports"]["3014/tcp"]
        loopback = next((port["HostPort"] for port in bindings if port["HostIp"] == "127.0.0.1"), None)
        if not loopback:
            raise ValueError("Tracker has no IPv4 loopback binding")
        with urlopen(f"http://127.0.0.1:{int(loopback)}/api/tracker", timeout=15) as response:
            payload = json.load(response)
        if payload.get("source") != "pipeline" or not isinstance(payload.get("vehicles"), list):
            raise ValueError("Tracker did not return a PostgreSQL position snapshot")

    def restore(self, state):
        before = state["pending"]["before"]
        image, web = before["image"], Path(before["web"])
        print(f"Restoring tracker image {image}", flush=True)
        overlay = web / "compose.release.yaml" if image.startswith(self.image_repo) else None
        self.switch(web, overlay, image)
        self.save({"deployed": before, "failed": state["pending"]["sha"]})

    def run(self, dry_run):
        pipeline = json.loads((self.pipeline_state / "state.json").read_text())
        active = pipeline["active"]
        sha = active["sha"]
        if not re.fullmatch(r"[0-9a-f]{40}", sha):
            raise ValueError("Invalid active release SHA")
        web = Path(active["path"]) / "web"
        overlay = web / "compose.release.yaml"
        state = self.read()
        if state.get("pending"):
            if dry_run:
                print("A previous tracker rollout needs rollback.")
            else:
                self.restore(state)
            return
        if not overlay.is_file():
            print("The active application release does not contain a tracker image definition yet.")
            return
        if pipeline.get("pending") or state.get("failed") == sha:
            return
        image = self.image_repo + sha
        container = self.container()
        current = container["Config"]["Image"]
        if current == image:
            print(f"Tracker already uses {sha[:12]}")
            return

        before = state.get("deployed") or {"image": current, "web": str(self.root)}
        if before["image"] != current:
            raise ValueError("Running tracker image does not match its recorded release")
        if not (Path(before["web"]) / "compose.yaml").is_file():
            raise ValueError("The existing tracker Compose files are needed for rollback")
        self.compose(web, overlay, image, "config", "--quiet")
        if dry_run:
            print(f"Tracker ready to pull {image}")
            return
        command("docker", "pull", image, timeout=240)
        state["pending"] = {"sha": sha, "before": before}
        self.save(state)
        try:
            self.switch(web, overlay, image)
        except (OSError, ValueError, KeyError, subprocess.SubprocessError):
            self.restore(state)
            raise
        self.save({"deployed": {"image": image, "web": str(web)}})
        print(f"Tracker verified and activated {sha}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    try:
        TrackerDeployment().run(args.dry_run)
    except (KeyError, OSError, ValueError, subprocess.SubprocessError) as error:
        print(f"Tracker rollout failed: {error}", file=sys.stderr)
        sys.exit(1)
