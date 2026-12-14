"""Ask the loopback Grafana datasource to run each panel for the fixture dates."""
import json
import argparse
import re

parser = argparse.ArgumentParser()
parser.add_argument("--sim-model")
args = parser.parse_args()
if args.sim_model and not re.fullmatch("[a-z0-9-]+-[0-9]{8}T[0-9]{6}Z", args.sim_model):
    raise ValueError("Bad model version")
import urllib.request
import urllib.error

BASE = "http://127.0.0.1:13000/api/"


def api(uri, body=None):
    request = urllib.request.Request(BASE + uri, headers={"Content-Type": "application/json"},
                                     data=json.dumps(body).encode() if body else None)
    try:
        with urllib.request.urlopen(request, timeout=40) as response:
            return json.load(response)
    except urllib.error.HTTPError as exc:
        if exc.code != 400:
            raise
        return json.load(exc)


dashboard = api("dashboards/uid/il14-local")["dashboard"]
print("Grafana", api("health")["version"], "panels", len(dashboard["panels"]))
errors = []
model = args.sim_model or next(v["current"]["value"] for v in dashboard["templating"]["list"] if v["name"] == "model")
checked = set()
for panel in dashboard["panels"]:
    for target in panel["targets"]:
        sql = target["rawSql"]
        if args.sim_model and "${model:sqlstring}" not in sql:
            continue
        checked.add(panel["id"])
        sql = sql.replace("${model:sqlstring}", "'" + model + "'")
        for name, value in {"route:raw": ".*", "route:sqlstring": "'1','66'",
                            "dataset:regex": ".*", "service_date:regex": ".*"}.items():
            sql = sql.replace("${" + name + "}", value)
        response = api("ds/query", {"from": "1794268800000", "to": "1797206400000" if args.sim_model else "1795392000000",
            "queries": [{**target, "rawSql": sql, "refId": "A", "intervalMs": 60000,
                         "maxDataPoints": 1200, "datasource": {"uid": "il14-postgres", "type": "postgres"}}]})
        result = response["results"]["A"]
        rows = sum(len(frame["data"]["values"][0]) for frame in result.get("frames", [])
                   if frame["data"]["values"])
        print(panel["id"], rows, result.get("error", "OK")[:130])
        if args.sim_model and panel["id"] == 12 and rows:
            print("MAE", result["frames"][0]["data"]["values"])
        if result.get("error") or (args.sim_model and not rows):
            errors.append(panel["id"])
if args.sim_model and not {4, 6, 12, 14}.issubset(checked):
    raise ValueError("Model panels missing")
if errors:
    raise SystemExit(f"Panel errors {errors}")
