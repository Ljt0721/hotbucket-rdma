"""After a failed original transfer, reconstruct the coordinator folder from independently verified chunks."""
import tarfile,hashlib,json,sys
from pathlib import Path
r=Path(__file__).resolve().parent;d=r/'main'
ref={p:h for h,p in (line.split() for line in (d/'remote.sha256').read_text().splitlines()) if '/server-node-' not in p}
cases={v['label']:v['case'] for v in json.loads((r/'main.json').read_text())['order']}
assert len(ref)==1372 and len(cases)==196
with tarfile.open(d/'coord-verified.tgz') as t:
 for m in t:
  if not m.isfile():continue
  body=t.extractfile(m).read()
  assert hashlib.sha256(body).hexdigest()==ref.pop(m.name)
  lab,n=Path(m.name).parts
  p=d/cases[lab]/'runs'/lab/n
  p.parent.mkdir(exist_ok=True,parents=True)
  if p.exists():assert p.read_bytes()==body
  else:
   with p.open('xb') as f:f.write(body)
assert not ref
print('Complete coordinator files restored')

