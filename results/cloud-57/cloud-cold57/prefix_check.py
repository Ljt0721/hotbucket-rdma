"""Check source projection, historical forecast inputs and decision prefixes independently."""
from method import *
import numpy as np,torch
sys.path.insert(0,str(R.parent/'rdma-hotbucket-lstm'))
from ml.replica_survival import make_network
torch.set_num_threads(1)
net=make_network('lstm',6,32).eval()
net.load_state_dict(torch.load(R/'lstm.pt',map_location='cpu',weights_only=True)['state'])
@torch.inference_mode()
def predict(h):
 scale=max(1.,h[-1],sum(h)/6.)
 x=np.array([[np.log1p(n/scale),0.,0.,float(n>0),(i+1)/6.] for i,n in enumerate(h)],dtype=np.float32)
 return float(net(torch.from_numpy(x[None]))[0])*scale
n=0;checks=0;details=[]
for c in ['reag','rnha','rprn']:
 raw=R/'raw'/(c+'.zst')
 assert sha(raw)==js(raw.with_suffix('.json'))['sha256']
 a=read(R/'raw'/(c+'-clean.csv'))
 assert len(a)==16384 and all(int(v['size'])>=0 and int(v['response'])>=0 for v in a)
 for j in range(4):
  for active in [80,15]:
   case=c+str(active);p=R/case if j==0 else R/'offline'/str(j)/case
   w,f=loadcase(p);plan=js(p/'inputs/plan.json')
   assert len(w)==16 and all(len(x)==256 for x in w)
   ids=[int(hashlib.sha256(z['key'].encode()).hexdigest()[:16],16) for z in a[j*4096:j*4096+4096]]
   assert [b for win in w for _,b in win]==[x%active for x in ids]
   plan.update({k+'_cost_ms':v for k,v in js(R/'rates56.json')['twitter-b1024'].items()})
   counts=[Counter(b for get,b in win) for win in w]
   for t in range(6,14):
    m=max(counts[t-1].values())
    if m<20:assert t not in f;continue
    b=min(i for i,x in counts[t-1].items() if x==m);assert b==int(f[t]['bucket'])
    h=[v[b] for v in counts[t-6:t]]
    v=predict(h);assert abs(v-float(f[t]['predicted_gets']))<1.e-4
    n+=1
   for arm in arms:
    full=run(w,f,arm,plan,js(R/'prior.json'))
    for t in range(6,14):
     truncated=run(w[:t]+[[]],{k:v for k,v in f.items() if k<=t},arm,plan,js(R/'prior.json'))
     assert truncated['log']==[v for v in full['log'] if v['window']<=t]
     assert truncated['actions']==[v for v in full['actions'] if v[0]<=t]
     checks+=1
   details.append(dict(case=case,segment=j,records=sum(map(len,w)),forecasts=len(f)))
write(R/'prefix-checks.csv',details)
print(n,'CDN forecasts independently reproduced;',checks,'CDN prefix checks passed')

