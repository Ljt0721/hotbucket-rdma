from pathlib import Path
from collections import Counter,defaultdict
import statistics as st,json,csv,hashlib
R=Path(__file__).resolve().parent
def read(p):
 with p.open(newline='') as f:return list(csv.DictReader(f))
def write(p,rows):
 with p.open('w',newline='') as f:
  w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def js(p):return json.loads(p.read_text())
def labels(root,tag):
 d=root/'main';cases=js(root/'main.json')['cases'][:6]
 manifest={(v['label'],v['file']):v['sha256'] for v in read(d/'raw-files.csv')}
 rows=[];hashes=[];skipped=[]
 for c in cases:
  for i in range(1,7):
   def get(a,k):
    l=f'b{i}-{c}-{a}';p=d/c/'runs'/l/k
    h=sha(p);assert manifest[l,k]==h
    hashes.append(dict(label=l,file=k,sha256=h))
    return read(p)
   ev=get('gate','events.csv')
   decisions={int(z['window']):z for z in get('gate','decisions.csv')}
   batches={};bywin=defaultdict(list);keyseq={}
   for a in ['gate','none']:
    times={};seq=[]
    for z in get(a,'operations.csv'):
     if z['operation']!='GET':continue
     w=int(z['window']);k=int(z['key'])%80;j=int(z['read_batch'])
     seq.append((w,j,z['key']))
     if a=='gate':bywin[w].append((j,k,int(z['node'])))
     assert times.setdefault((w,j),float(z['elapsed_ms']))==float(z['elapsed_ms'])
    assert len(times)==128 and len(seq)==4096
    keyseq[a]=seq;batches[a]=times
   assert keyseq['none']==keyseq['gate']
   for z in ev:
    t=int(z['window']);b=int(z['bucket']);target=int(z['target'])
    if sum(abs(t-int(o['window']))<3 for o in ev)>1:
     skipped.append(dict(case=c,block=i-1,window=t));continue
    n=sum(k==b for w in range(t) for j,k,node in bywin[w])
    repeat=int(all(sum(k==b for j,k,node in bywin[w])>=20 for w in (t-2,t-1)))
    start=defaultdict(Counter);after=defaultdict(Counter)
    for j,k,node in bywin[t-1]:
     start[j][b%3 if k==b else node]+=1
     if k==b:node=target if n%2 else b%3;n+=1
     after[j][node]+=1
    relief=sum(max(start[j].values())-max(after[j].values()) for j in start)
    def ms(a):
     v=[m for (w,j),m in batches[a].items() if t<=w<t+3];assert len(v)==24
     return sum(v)
    a=ms('none');u=ms('gate');cost=float(z['elapsed_ms'])
    rows.append(dict(case=c,window=t,block=i-1,bucket=b,target=target,gross=float(decisions[t]['estimated_benefit_ms']),relief=relief,repeat=repeat,home_ms=a,read_ms=u,install_ms=cost,net_ms=a-u-cost))
 write(R/(tag+'-hashes.csv'),hashes);write(R/(tag+'-pairs.csv'),rows)
 if skipped:write(R/(tag+'-overlap.csv'),skipped)
 result=[]
 for c,t in sorted(set((q['case'],q['window']) for q in rows)):
  g=[q for q in rows if q['case']==c and q['window']==t]
  assert len(g)==6 and len(set((q['bucket'],q['target'],q['gross'],q['relief'],q['repeat']) for q in g))==1
  result.append(dict(case=c,window=t,**{k:g[0][k] for k in ['bucket','target','gross','relief','repeat']},mean_ms=st.mean(x['net_ms'] for x in g),sd_ms=st.stdev(x['net_ms'] for x in g)))
 print(tag,len(result),'distinct copies',len(skipped),'excluded overlapping observations')
 return result
if __name__=='__main__':
 import numpy as np
 a=labels(R.parent/'cloud-joint59','train');write(R/'train.csv',a)
 x=np.array([[z[k] for k in ['gross','relief','repeat']] for z in a])
 y=np.array([z['mean_ms'] for z in a])
 scale=x.std(0);assert min(scale)>0
 X=(x-x.mean(0))/scale
 beta=np.linalg.solve(X.T@X+3*np.eye(3),X.T@(y-y.mean()))/scale
 model=dict(intercept=y.mean()-x.mean(0)@beta,coef=beta.tolist(),mean=y.mean(),scale=scale.tolist(),centres=x.mean(0).tolist())
 (R/'model.json').write_text(json.dumps(model,indent=2));print(model)
 (R/'fit.sha256').write_text(''.join(sha(R/p)+'  '+p+'\n' for p in ['protocol.md','labels.py','train.csv','train-pairs.csv','train-hashes.csv','model.json']))
