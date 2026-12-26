from pathlib import Path
import sys,numpy as np, hashlib,json,csv
out=Path(__file__).resolve().parent
root=Path(sys.argv[1]) if len(sys.argv)>1 else out.parents[1]/'cloud'
b=root/'battlefield'
def sha(x):return hashlib.sha256(x).hexdigest()
def save(name,rows):
 with (out/name).open('w',encoding='utf8',newline='') as f:
  w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)
frozen=[s.split() for s in (b/'FROZEN_SHA256_V4.txt').read_text().splitlines() if s and not s.startswith('#')]
for h,n in frozen:assert sha((b/n).read_bytes())==h,n
refs=json.loads((b/'v4_reference_content_sha256.json').read_text())
manifest=[];scores=[];checked=set()
def measure(tag,unit,r,w):
 assert r.shape==w.shape==(864,256) and (r.sum(1)>0).all()
 x=r/r.sum(1,keepdims=True)
 idx=np.argsort(-r,axis=1,kind='stable')[:,:8]
 hits=np.zeros(r.shape,bool);np.put_along_axis(hits,idx,True,axis=1)
 def overlap(h):return (hits[h:] & hits[:-h]).sum(1).mean()/8
 freq=hits.sum(0).astype(float)
 null=(freq*(freq-1)).sum()/(len(r)*(len(r)-1)*8)
 scores.append(dict(group=tag,id=unit,read_share=r.sum()/(r.sum()+w.sum()),top8=(x*hits).sum(1).mean(),ret5=overlap(1),ret60=overlap(12),unordered=null,excess60=overlap(12)-null,tie8=(np.sort(r,axis=1)[:,-8]==np.sort(r,axis=1)[:,-9]).mean()))
for tag in ['v4','v4_low','v4_high']:
 for i in range(60):
  n=f'scenarios_{tag}/scenario_{i:03d}'
  with np.load(b/(n+'.npz'),allow_pickle=False) as z:r,w=z['gets'],z['puts']
  for a in (r,w):
   assert a.shape==(8640,256) and np.isfinite(a).all() and (a>=0).all() and (a==np.floor(a)).all(),n
  h=sha(r.tobytes()+w.tobytes())
  if n in refs:assert refs[n]==h;checked.add(n)
  manifest.append(dict(group=tag,scenario=i,split='train' if i<40 else 'validation' if i<50 else 'evaluation',content_sha256=h,reads=int(r.sum(dtype='float64')),writes=int(w.sum(dtype='float64')),zero_read_windows=int((r.sum(1)==0).sum()),reference=int(n in refs)))
  if i>=50:measure(tag,i,*[a.astype(float).reshape(864,10,256).sum(1) for a in (r,w)])
assert checked==set(refs)
save('manifest.csv',manifest)
path=root/'alibaba/buckets_B256.npz'
with np.load(path) as z:
 r,w=z['R'].astype(float),z['W'].astype(float)
 for j in range(4):
  for day in [19,22]:
   sl=slice((day-1)*288,(day+2)*288)
   measure('Alibaba',f'layout{j}_day{day}',r[j,sl],w[j,sl])
save('profiles.csv',scores)
print('frozen',len(frozen),'ref',len(checked),'distinct',len(set(m['content_sha256'] for m in manifest)),'empty',sum(m['zero_read_windows'] for m in manifest),'Alibaba',sha(path.read_bytes()))
for g in dict.fromkeys(row['group'] for row in scores):
 rows=[row for row in scores if row['group']==g]
 print(g,[(k,round(100*np.mean([row[k] for row in rows]),3)) for k in list(rows[0])[2:]])

