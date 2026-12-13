"""Generate one-shot copies for the lab scheduler. Production crons are untouched."""
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[1]
test_id = sys.argv[1]
if test_id not in {"silver", "hourly", "ml", "daily", "kafka_silver", "kafka_hourly"}:
    raise ValueError("Unknown rehearsal")
if any(line.lower() == "lab_unified=true" for line in (root / ".env.local").read_text().splitlines()):
    raise ValueError("Use a split lab for rehearsals")
name = test_id.removeprefix("kafka_")
target = root / ".validation/dags" / ("once_" + test_id + ".py")
guard = """import os
import sys
sys.path.insert(0, "/opt/airflow/dags/business")
if os.getenv("IL14_ENVIRONMENT") != "lab":
    raise RuntimeError("Test copy outside lab")
"""
if name == "daily":
    src = (root / "dags/il14_daily_historical.py").read_text()
    src = src.replace('dag_id="il14_daily_historical"', 'dag_id="once_daily"')
    src = src.replace('CronTriggerTimetable("0 12 * * *", timezone=MBTA)', '"@once"')
else:
    src = (root / "dags/il14_workflows.py").read_text()
    header, blocks = src.split("with workflow(", 1)
    blocks = blocks.split("with workflow(")
    block, when = {"silver": (0, "2026, 11, 21, 18"), "hourly": (1, "2026, 11, 22, 1, 10"),
                   "ml": (2, "2026, 12, 12, 2")}[name]
    src = header + "with workflow(" + blocks[block]
    src = src.replace('dag_id=name,', 'dag_id="once_' + name + '",')
    src = src.replace('2026, 11, 17, tz=', when + ', tz=')
    src = src.replace('CronTriggerTimetable(cron, timezone="UTC")', '"@once"')
    if test_id.startswith("kafka_"):
        src = src.replace('dag_id="once_' + name + '"', 'dag_id="once_' + test_id + '"')
        src = src.replace('execute_spark(stage("stream"), source)',
                          'execute_spark(stage("stream"), source, *(["interrupt"] if source == "positions" else []))')
    else:
        src = src.replace('Param("kafka",', 'Param("fixture",')
src = src.replace("is_paused_upon_creation=True", "is_paused_upon_creation=False")
with target.open("x", encoding="utf8") as f:
    f.write(guard + src)
