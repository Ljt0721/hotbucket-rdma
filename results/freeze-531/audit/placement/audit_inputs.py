from pathlib import Path
import itertools,numpy as np,hashlib,tarfile,struct,json,csv
p=Path('cloud-v1-531')
old=Path('cloud-v1-gate-16services')
r=Path(__file__).parent
def digest(x):return hashlib.sha256(x).hexdigest()
def fingerprint(f):
 with np.load(f) as z:
  return digest(b''.join(np.asarray(z[k],dtype='<f8').tobytes() for k in ('gets','puts')))
seen={fingerprint(f) for f in Path('cloud/battlefield/scenarios').glob('scenario_*.npz')}
assert len(seen)>=60
with tarfile.open(old/'upload.tgz') as a, tarfile.open(p/'upload.tgz') as b:
 for k in ['inputs/m20.bin','inputs/m5.bin','inputs/m10.bin','source/rdma/v1_models.cpp','source/rdma/v1_models.hpp']:
  assert a.extractfile(k).read()==b.extractfile(k).read()==(p/k).read_bytes()
 for k in b.getnames():
  if k.startswith('inputs/large-'):assert b.extractfile(k).read()==(p/k).read_bytes()
print('Model weights and inference match trial 2. Archived inputs match local copies.')
rows=[]
for scenario in range(531001,531011):
 f=p/f'scenarios/{scenario}.npz'
 h=fingerprint(f);assert h not in seen;seen.add(h)
 d=np.load(f)
 for k in ['gets','puts']:
  arr=d[k];assert arr.shape==(600,256) and np.all(np.isfinite(arr)&(arr>=0)&(arr==np.floor(arr)))
 for block in range(3):
  raw=(p/f'inputs/large-sleep-b{block}-s{scenario}.bin').read_bytes()
  assert struct.unpack_from('<8sQ4d4i',raw)==(b'V2TIMED1',900000+scenario,0.37,8.94,0.74,1.,391,6,6,0)
  w=np.frombuffer(raw,'<i4',offset=1088).reshape(6,-1)
  if not block:w0=w
  assert np.array_equal(w[:,:-14],w0[:,:-14])
  for axis in [0,1]:assert (np.sort(w[:,-14:-8],axis=axis)==np.array([0,10,11,12,13,14]).reshape((6,1) if axis==0 else (1,6))).all()
  for i,z in enumerate(w):
   t=z[0];assert 30+i*95<=t<125+i*95
   assert np.array_equal(z[514:-14].reshape(2,27,256),np.stack([d[k][t-27:t] for k in ['gets','puts']]))
   rows.append([scenario,h,block,i,t,int(z[2:258].sum()),int(z[258:514].sum()),digest(z[:-14].tobytes())])
with (r/'streams.csv').open('w',newline='') as f:
 wr=csv.writer(f);wr.writerow('scenario digest block index t reads writes target_and_history_hash'.split());wr.writerows(rows)
print(len(rows),'streams including repetitions,',len(set(x[-1]for x in rows)),'unique.')

