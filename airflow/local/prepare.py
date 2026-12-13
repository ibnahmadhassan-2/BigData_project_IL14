"""Make private settings once and render the dashboard without editing D's sources."""
import json
import re
import secrets
from pathlib import Path

root = Path(__file__).resolve().parents[1]
env = root / ".env.local"
if not env.exists():
    with env.open("x", encoding="ascii") as out:
        for name in ("LAB_DB", "LAB_READ", "LAB_STORAGE", "LAB_ADMIN", "LAB_JWT", "LAB_UI"):
            print(f"{name}={secrets.token_hex(24)}", file=out)
        print("LAB_MODEL=mbta-observed-20261212T020000Z", file=out)
settings = dict(line.split("=", 1) for line in env.read_text().splitlines() if "=" in line)
version = settings["LAB_MODEL"]
if not re.fullmatch(r"[A-Za-z0-9._-]{1,128}", version):
    raise ValueError("Bad LAB_MODEL")
out = root / ".validation"
out.mkdir(exist_ok=True)
(out / "dags").mkdir(exist_ok=True)
dashboard = (root.parent / "grafana/dashboards/il14.json").read_text(encoding="utf8")
data = json.loads(dashboard.replace("'silver-observed-20261116-20-v2'", "${model:sqlstring}"))
models = "SELECT model_version FROM public.il14_delay_predictions GROUP BY 1 ORDER BY MAX(computed_at) DESC"
data["templating"]["list"].append(dict(
    name="model", label="Model version", type="query", refresh=1,
    datasource={"type": "postgres", "uid": "il14-postgres"},
    query=models, definition=models, includeAll=False, multi=False,
    current={"selected": True, "text": version, "value": version}))
data.update(uid="il14-local", title="IL14 · Validation locale", time={
    "from": "2026-11-10T00:00:00Z", "to": "now"})
(out / "il14.json").write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf8")
