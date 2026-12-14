import sys,subprocess,pathlib,os,json,collections
from jsonschema import Draft202012Validator,FormatChecker

os.environ['PYTHON_DOTENV_DISABLED']='1'
d=pathlib.Path('airflow/.validation/sim13').resolve()
import hashlib,zipfile,urllib.request,shutil,datetime
d.mkdir(parents=True,exist_ok=True)
z=d/'MBTA_GTFS.zip'
url='https://cdn.mbta.com/MBTA_GTFS.zip'
if not z.exists():
    with urllib.request.urlopen(url,timeout=100) as r,z.open('xb') as f:
        shutil.copyfileobj(r,f)
h=hashlib.sha256(z.read_bytes()).hexdigest()
if h!='3e8bd50f47177308431f1fee9c646ba83a81a58600976ff359522a97101eb0ef':
    raise ValueError("Use the archived December snapshot or choose new dates and a new run ID")
with zipfile.ZipFile(z) as a:
    for name in ('agency','routes','trips','stops','stop_times','calendar','calendar_dates','frequencies'):
        p=name+'.txt'
        if p in a.namelist() and not (d/p).exists():
            a.extract(p,d)
if not (d/'manifest.json').exists():
    (d/'manifest.json').write_text(json.dumps(dict(source_url=url,sha256=h,retrieved_at=datetime.datetime.now(datetime.timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'))))
code=subprocess.check_output(['git','show','9fa6e81:simulator/replay.py'])
if hashlib.sha1(b"blob "+str(len(code)).encode()+b"\0"+code).hexdigest() != "743ff985271703e7b6fa4062a88014e49d8c2aa1":
    raise ValueError("Unexpected simulator source")
p=d/'simulator/replay.py'
p.parent.mkdir(exist_ok=True)
if not p.exists(): p.write_bytes(code)
assert p.read_bytes()==code
sys.path.insert(0,str(p.parent))
from replay import generate_events
schema=json.loads(pathlib.Path('contracts/team/schemas/stop_event.schema.json').read_text())
validator=Draft202012Validator(schema,format_checker=FormatChecker())
dates=['2026-12-%02d'%i for i in range(7,12)]
tot=collections.Counter()
with (d/'events.jsonl').open('x') as f:
 for i,x in enumerate(generate_events(d,'il14-dec07-11',14,dates,routes=['1'],ingested_at='2026-12-12T12:00:00Z')):
  validator.validate(x);tot[x['service_date']]+=1
  f.write(json.dumps(dict(offset=i,key=x['stop_key'],value=json.dumps(x)))+'\n')
print(tot,sum(tot.values()))
