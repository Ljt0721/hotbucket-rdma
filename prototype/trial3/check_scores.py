from pathlib import Path
import json,struct,io,tarfile,csv,numpy as np
root=Path(__file__).resolve().parent
name='large-sleep-b0-s531001'
data=(root/'inputs'/(name+'.bin')).read_bytes()
_,_,price,cost,scale,rate,*_=struct.unpack('<8sQ4d4i',data[:64])
home=np.frombuffer(data,'<i4',256,64)
w=np.frombuffer(data,'<i4',2+56*256,1088)
assert w[0]==60
hist=w[2:].reshape(56,256)
raw=hist[2:10].astype(float)
writes=hist[36+1]
x=np.log1p(raw/raw.mean(1)[:,None]).reshape(8,16,16)
z=np.pad(x,((0,0),(1,1),(1,1)))
x=np.stack([x]+[z[:,i:i+16,j:j+16] for i in range(3) for j in range(3) if (i,j)!=(1,1)],-1).reshape(8,256,9).astype('f')
f=(root/'inputs/m20.bin').open('rb')
def block(size=4):
 n=int.from_bytes(f.read(8),'little')
 return np.frombuffer(f.read(size*n),'<f'+str(size))
block(8)
for _ in range(6):block()
for size in [9,64]:
 wi=block().reshape(256,size);wh=block().reshape(256,64);b=block()
 seq=[];h=c=np.zeros((256,64),'f')
 for step in x:
  i,j,g,o=np.split(step@wi.T+h@wh.T+b,4,axis=1)
  c=c/(1+np.exp(-j))+np.tanh(g)/(1+np.exp(-i))
  h=np.tanh(c)/(1+np.exp(-o));seq.append(h)
 x=seq
p=np.maximum(0,np.expm1((h@block()+block()).astype(float)))
with tarfile.open(root/'results'/(name+'.tgz')) as tar:
 def rows(k):return [r for r in csv.DictReader(io.TextIOWrapper(tar.extractfile(name+'/'+k+'.csv'))) if r['index']=='0']
 log=rows('copies');win=rows('windows')
def ops(a):return [(int(r['cell']),int(r['target'])) for r in log if r['arm']==a]
load=np.bincount(home,p);plan=[]
for a in np.argsort(-p,kind='stable')[:8]:
 t=min((i for i in range(16) if i!=home[a]),key=load.__getitem__)
 load[home[a]]-=p[a]/2;load[t]+=p[a]/2;plan.append((int(a),t))
assert plan==ops('lstm_20')
p*=rate*raw[-1].sum()/p.sum()
load=np.bincount(home,p+rate*writes);before=max(load)
scores=[[0,0,0,0,0]]
for k,(a,t) in enumerate(plan,1):
 load[home[a]]-=p[a]/2;load[t]+=p[a]/2+rate*writes[a]
 r=before-max(load);v=scale*price*r
 scores.append([k,r,v,cost*k,v-cost*k])
keep=max(scores,key=lambda r:r[-1])[0]
assert keep==2 and plan[:keep]==ops('lstm_20_gate')
print(np.round(scores,2))
results=[]
for r in win:
 if r['arm'] in ['none','lstm_20','lstm_20_gate']:
  ms=[float(r[k+'_ms']) for k in ['plan','copy','serve']]
  results.append([r['arm'],int(r['copies']),*ms,sum(ms)])
print(results)
cpp=(root/'source/rdma/v1_gate_main.cpp').read_text().splitlines()
out=dict(scores=scores,plan=plan,results=results,code='\n'.join(cpp[135:149]),events=log)
print('Verified both plans against the original log.')

