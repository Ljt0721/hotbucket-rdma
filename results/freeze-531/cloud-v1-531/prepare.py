from pathlib import Path
import hashlib,json,struct,tarfile,random,sys,time
import numpy as np
p=Path(__file__).resolve().parent
old=p.parent/'cloud-v1-gate-16services'
assert not (p/'completed.jsonl').exists()
sys.path.insert(0,str(p.parent/'cloud/battlefield'))
from battlefield_sim import simulate
def sha(f):return hashlib.sha256(f.read_bytes()).hexdigest()
assert sha(old/'upload.tgz') in (old/'FROZEN_SHA256.txt').read_text()
src=p/'source/rdma/v1_gate_main.cpp'
with tarfile.open(old/'upload.tgz') as z:
 s=z.extractfile('source/rdma/v1_gate_main.cpp').read().decode()
s=s.replace('{"lstm_20_gate", kLstm, 20, true}};', '{"lstm_20_gate", kLstm, 20, true}, {"last_20_gate", kLast, 20, true}};')
assert 'last_20_gate' in s
src.write_bytes(s.encode())
a=(old/'run.py').read_text(encoding='utf-8-sig').replace('cloud-v1-gate-16services','cloud-v1-531').replace('17900','18120').replace('rm -rf {REMOTE} && mkdir -p {REMOTE}','mkdir -p {REMOTE}').replace('rm -rf {d} && mkdir -p {d}', 'if [ -d {d} ]; then mv {d} {d}.prior-$(date +%s); fi; mkdir -p {d}').replace('20261226','20261226531')
a=a[:a.index('    for phase, wait, block in')]+'''    for phase, wait, block in [('large','sleep',b) for b in range(3)]:
'''+a[a.index('        rows = [dict(x, label='):]
a=a.replace("if __name__ == '__main__':","if __name__ == '__main__':\n    assert not TEST")
(p/'run.py').write_text(a,encoding='utf8')
runs=[];ids=[0,11,14,12,13,10];arms=['none','last_1_gate','last_20_gate','ff_20_gate','lstm_20_gate','lstm_20']
mapping=(p/'inputs/large-sleep-b0-s52.bin').read_bytes()[64:1088]
(p/'scenarios').mkdir(exist_ok=True)
for seed in range(531001,531011):
 g,u,_,_=simulate(seed)
 assert g.shape==u.shape==(600,256) and np.isfinite(g+u).all() and min(g.min(),u.min())>=0
 np.savez_compressed(p/f'scenarios/{seed}.npz',gets=g,puts=u)
 rng=np.random.default_rng(700000+seed)
 windows=[]
 for i in range(6):
  t=int(rng.integers(30+i*95,125+i*95))
  windows.append(np.r_[t,0,rng.poisson(g[t]),rng.poisson(u[t]),g[t-27:t].flatten(),u[t-27:t].flatten()].astype('<i4'))
 for b in range(3):
  name=f'large-sleep-b{b}-s{seed}.bin'
  data=struct.pack('<8sQ4d4i',b'V2TIMED1',900000+seed,.370,8.94,.74,1.,391,6,6,0)+mapping
  base=rng.permutation(ids)
  for w,j in zip(windows,rng.permutation(6)):
   data+=w.tobytes()+np.r_[np.roll(base,j),np.zeros(8)].astype('<i4').tobytes()
  assert len(data)==1088+6*57408
  (p/'inputs'/name).write_bytes(data)
  runs.append(dict(phase='large',wait='sleep',block=b,scenario=seed,file=name,value_bytes=2656,windows=6,arms=arms,copy_price=8.94,request_price=.370))
 print(seed,flush=True)
(p/'runs.json').write_text(json.dumps(runs,indent=2))
with tarfile.open(p/'upload.tgz','w:gz') as z:
 z.add(p/'source',arcname='source')
 for f in sorted((p/'inputs').glob('*.bin')):
  if f.name!='large-sleep-b0-s52.bin':z.add(f,arcname='inputs/'+f.name)
(p/'FROZEN_SHA256.txt').write_text(''.join(sha(f)+'  '+f.relative_to(p).as_posix()+'\n' for f in [p/n for n in ['PROTOCOL.md','prepare.py','run.py','runs.json','upload.tgz']]+sorted((p/'scenarios').glob('*.npz'))))

