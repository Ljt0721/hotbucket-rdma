import json,hashlib,tarfile,csv,sys
from pathlib import Path
r=Path(__file__).resolve().parent
phase=sys.argv[1];out=r/phase
for line in (r/'frozen.sha256').read_text().splitlines():
 h,name=line.split();assert hashlib.sha256((r/name).read_bytes()).hexdigest()==h
order=json.loads((r/(phase+'.json')).read_text())['order']
paths={v['label']:out/v['case']/'runs'/v['label'] for v in order}
seen=set()
with (out/'raw-files.csv').open('w',newline='') as f:
 w=csv.writer(f);w.writerow(['role','label','file','bytes','sha256'])
 for role in ['coord','a','b','c']:
  with tarfile.open(out/('coord-verified.tgz' if role=='coord' else role+'.tgz')) as t:
   for m in t:
    if not m.isfile():continue
    k,n=Path(m.name).parts
    assert (k,n) not in seen;seen.add((k,n))
    b=t.extractfile(m).read();assert (paths[k]/n).read_bytes()==b
    w.writerow([role,k,n,len(b),hashlib.sha256(b).hexdigest()])
for k in paths:
 assert {v for label,v in seen if label==k}==set('schedule.csv rpc.csv events.csv operations.csv decisions.csv stdout.log stderr.log server-node-0.log server-node-1.log server-node-2.log'.split())
print(len(paths),len(seen),'archive files checked')


