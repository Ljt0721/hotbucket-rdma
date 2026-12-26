"""Second transport for unmodified coordinator logs; no replay."""
from pathlib import Path
import subprocess,tarfile,hashlib,sys,json,concurrent.futures as cf,time
r=Path(__file__).resolve().parent;d=r/'main'
ref={p:h for h,p in (line.split() for line in (d/'remote.sha256').read_text().splitlines()) if '/server-node-' not in p}
assert len(ref)==1372
dst='/root/cloud-node56-main'
order=json.loads((r/'main.json').read_text())['order']
cases={v['label']:v['case'] for v in order}
def part(i):
 labels=list(cases)[i::8]
 cmd=['ssh','-T','-F',str(r.parent/'cloud-20261205-042456/ssh.conf'),'-o','BatchMode=yes','-o','StrictHostKeyChecking=yes','-o','ConnectTimeout=15','fyp-coord',f'tar -C {dst} -czf - '+' '.join(labels)]
 p=d/('chunk%d.tgz'%i)
 if not p.exists():
  with p.open('xb') as f:subprocess.run(cmd,stdout=f,timeout=900,check=True)
 valid=set()
 with tarfile.open(p) as t:
  for m in t:
   if not m.isfile():continue
   assert m.name in ref and m.name not in valid
   data=t.extractfile(m).read()
   assert hashlib.sha256(data).hexdigest()==ref[m.name];valid.add(m.name)
 print(i,len(valid),flush=True)
 return valid
with cf.ThreadPoolExecutor(4) as pool:
 assert set.union(*list(pool.map(part,range(8))))==set(ref)
with tarfile.open(d/'coord-verified.tgz','x:gz',compresslevel=2) as arc:
 for i in range(8):
  with tarfile.open(d/f'chunk{i}.tgz') as t:
   for m in t:
    if m.isfile():arc.addfile(m,t.extractfile(m))
print('All coordinator records independently verified.')

