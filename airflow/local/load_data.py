"""Feed private MinIO settings to seed.py without writing credentials to stdout."""
import argparse
import json
import subprocess
from pathlib import Path
from dotenv import dotenv_values

parser = argparse.ArgumentParser()
parser.add_argument("--resume", action="store_true")
args = parser.parse_args()
cfg = dotenv_values(Path(__file__).resolve().parents[1] / ".env")
src = {k: cfg[k] for k in ("MINIO_ACCESS_KEY", "MINIO_SECRET_KEY")}
if not all(src.values()):
    raise ValueError("Missing local MinIO settings")
cmd = ["docker", "exec", "-i", "il14-lab-orchestrator-1", "python", "-B", "/opt/local/seed.py"]
subprocess.run(cmd + (["--resume"] if args.resume else []), input=json.dumps(src).encode(), check=True)
