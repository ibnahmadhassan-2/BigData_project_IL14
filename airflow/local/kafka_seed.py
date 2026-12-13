"""Publish the three local contract samples only via the lab container, never the host broker."""
import json
import subprocess
import sys
from pathlib import Path
from jsonschema import Draft202012Validator, FormatChecker

root = Path(__file__).resolve().parents[2]
broker = "il14-lab-kafka-1"
info = json.loads(subprocess.check_output(["docker", "inspect", broker]))[0]
if (set(info["NetworkSettings"]["Networks"]) != {"il14-lab_default"}
        or info["HostConfig"]["PortBindings"]
        or info["Config"]["Labels"].get("com.docker.compose.project") != "il14-lab"):
    raise RuntimeError("Refusing a non-isolated Kafka target")
pair = json.loads((root / "spark/fixtures/mbta-matched.json").read_text())
pair["vehicle_position"] = json.loads((root / "contracts/vehicle_position.example.json").read_text())
for name, topic in [("vehicle_position", "positions_vehicules"), ("schedule", "horaires_theoriques"),
                    ("prediction", "predictions_arrets")]:
    if "--position-only" in sys.argv and name != "vehicle_position":
        continue
    record = pair[name]
    schema = json.loads((root / "contracts" / (name + ".schema.json")).read_text())
    Draft202012Validator(schema, format_checker=FormatChecker()).validate(record)
    key = record.get("schedule_id") or record["vehicle_id"]
    if "--publish" in sys.argv:
        subprocess.run(["docker", "exec", "-i", broker, "/opt/kafka/bin/kafka-console-producer.sh",
                        "--bootstrap-server", "localhost:29092", "--topic", topic, "--sync",
                        "--property", "parse.key=true", "--property", "key.separator=|"],
                       input=(key + "|" + json.dumps(record) + "\n").encode(), check=True)
    print(topic, "published" if "--publish" in sys.argv else "validated")
