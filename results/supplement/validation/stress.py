"""Exploratory matched stress test, runs independently of the thesis evaluators."""
from pathlib import Path
import sys,numpy as np,csv
out=Path(__file__).resolve().parent
root=Path(sys.argv[1]) if len(sys.argv)>1 else out.parents[1]/'cloud'
rows=[]
def run(tag,uid,r,w):
 assert r.shape==w.shape==(864,256)
 rank=np.argsort(-r,axis=1,kind='stable')
 for k in [4,8,16]:
  for h in [1,12]:
   c=rank[:-h,:k]; ix=np.arange(len(c))
   for seed in range(4):
    home=np.random.default_rng(20261215+seed).permutation(256)%16
    base=(r+w)[:,np.argsort(home)].reshape(864,16,16).sum(2)
    for mode in ['past','target']:
     est=base[:-h].copy() if mode=='past' else base[h:].copy()
     val=base[h:].copy()
     for key in c.T:
      src=home[key];loads=est.copy();loads[ix,src]=np.inf
      dst=loads.argmin(1)
      j=ix if mode=='past' else ix+h
      est[ix,src]-=r[j,key]/2;est[ix,dst]+=r[j,key]/2+w[j,key]
      val[ix,src]-=r[ix+h,key]/2;val[ix,dst]+=r[ix+h,key]/2+w[ix+h,key]
     assert np.all(val>=0) and np.allclose(val.sum(1),base[h:].sum(1)+w[ix[:,None]+h,c].sum(1))
     if mode=='target':assert np.array_equal(val,est)
     rows.append([tag,uid,k,h*5,seed,mode,1-val.max(1).sum()/base[h:].max(1).sum()])
for tag in ['v4','v4_low','v4_high']:
 for i in range(50,60):
  with np.load(root/'battlefield'/('scenarios_'+tag)/f'scenario_{i:03d}.npz') as z:run(tag,str(i),*[z[n].astype(float).reshape(864,10,256).sum(1) for n in ('gets','puts')])
with np.load(root/'alibaba/buckets_B256.npz') as z:
 r,w=z['R'].astype(float),z['W'].astype(float)
 for j in range(4):
  for day in [19,22]:
   sl=slice((day-1)*288,(day+2)*288)
   run('Alibaba',f'layout{j}_day{day}',r[j,sl],w[j,sl])
with (out/'stress.csv').open('w',newline='') as f:
 t=csv.writer(f);t.writerow(['group','id','k','lag_min','map','info','saving']);t.writerows(rows)
for tag in ['v4','v4_low','v4_high','Alibaba']:
 for h in [5,60]:
  print(tag,h,[(k,mode,round(100*np.mean([a[-1] for a in rows if a[0]==tag and a[2]==k and a[3]==h and a[5]==mode]),2)) for k in [4,8,16] for mode in ['past','target']])
