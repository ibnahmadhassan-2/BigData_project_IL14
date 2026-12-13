"""One Spark process group at a time. Only the shared Unix socket can submit work."""
import json
import os
import signal
import socketserver
import subprocess
import sys
from pathlib import Path

SOCKET = Path("/run/il14/spark.sock")
STAGES = {"silver", "gold", "report", "observed-refresh", "stream", "hourly",
          "verify-hourly", "refresh", "gate", "train", "evaluate", "predict"}


class Job(socketserver.StreamRequestHandler):
    def handle(self):
        argv = json.loads(self.rfile.readline(8192))
        if (not isinstance(argv, list) or not argv or not all(isinstance(x, str) for x in argv)
                or argv[0].removeprefix("kafka-") not in STAGES):
            raise ValueError("Unrecognized job")
        print("Started", argv[0], flush=True)
        proc = subprocess.Popen([sys.executable, "-m", "airflow_jobs", *argv],
                                stdout=subprocess.PIPE, text=True, start_new_session=True)
        try:
            output, _ = proc.communicate(timeout=1980)
        except subprocess.TimeoutExpired:
            os.killpg(proc.pid, signal.SIGKILL)
            proc.wait()
            raise
        print("Finished", argv[0], proc.returncode, flush=True)
        self.wfile.write(json.dumps([proc.returncode, output[-65536:]]).encode() + b"\n")


if __name__ == "__main__":
    if SOCKET.is_socket():
        SOCKET.unlink()
    with socketserver.UnixStreamServer(str(SOCKET), Job) as server:
        SOCKET.chmod(0o660)
        server.serve_forever()
