"""Matched single-copy AIS service replay from archived five-minute forecasts."""
from pathlib import Path
import csv,tarfile,shutil,hashlib,json,random
import numpy as np
r=Path(__file__).resolve().parent
old=r.parent/'cloud-payload56'
ref=r.parent/'rdma-hotbucket-lstm/studies/2026-12-final/cloud-model-check'
cloud=r.parent/'cloud'
seed=562213
rng=random.Random(seed)
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def write(p,header,data):
 with p.open('w',newline='') as f:
  w=csv.writer(f);w.writerow(header.split());w.writerows(data)
zpath=cloud/'round3/results/pred_export_ais_jan_H5.npz'
z=np.load(zpath);keys=list(z['keys'])
origin={zpath.name:sha(zpath)}
shutil.copytree(r.parent/'cloud-cost55-20261222/source',r/'source')
shutil.copyfile(ref/'rdma_kv_main.cpp',r/'source/rdma/rdma_kv_main.cpp')
for name in ['verify.py','deploy.py']:shutil.copyfile(old/name,r/name)
shutil.copytree(old/'auditlib',r/'auditlib',ignore=shutil.ignore_patterns('__pycache__'))
for p in [cloud/'round3/gen_gate.py',cloud/'round3/node_aware.py',zpath]:
 shutil.copyfile(p,r/p.name)
regions=[2,3,6,7]
cases=[f'r{i}' for i in regions]
B=256;homes=np.arange(B)%3;start=840;W=16;per=384
models=['last','ewma','lstm']
arms=['none']+[m+'-'+s for m in models for s in ['global','node']]
for i,case in zip(regions,cases):
 p=r/case;p.mkdir()
 src=cloud/f'ais/data/r{i}_d17.npz'
 origin[src.name]=sha(src);shutil.copyfile(src,r/src.name)
 raw=np.load(src)['gets'].astype(float)
 g=raw[start:start+W];assert g.shape==(W,B) and g.sum()>0
 # Scale total reads for the segment. Forecasts never use scaled counts.
 y=g*(per*W/g.sum());counts=y.astype(int)
 for t,row in enumerate(y):
  rem=int(round(row.sum()))-counts[t].sum()
  counts[t,np.argsort(-(row-counts[t]),kind='stable')[:rem]]+=1
 k=keys.index(str((i,17)))
 a=float(z['ewma_alpha']);s=raw[0].copy();sm=[s]
 for v in raw[1:]:s=a*v+(1-a)*s;sm.append(s)
 ew=z['ewma'][k,start:start+W].astype(float)
 assert np.allclose(ew,np.array(sm)[start-5:start+W-5],rtol=1.e-5)
 preds=dict(last=raw[start-5:start+W-5],ewma=ew,lstm=np.maximum(0,np.expm1(z['lstm'][k,start:start+W].astype(float))))
 np.savez_compressed(p/'inputs.npz',counts=counts,**preds)
 rows=[];vr=random.Random(seed);rr=random.Random(seed+i)
 for key in range(1024):rows.append([len(rows),0,'CREATE',key,'%032x'%vr.getrandbits(128)])
 rows.append([len(rows),0,'WINDOW',0,''])
 for key in range(256):rows.append([len(rows),0,'GET',key,''])
 nxt=[0]*B
 for t,cnt in enumerate(counts):
  rows.append([len(rows),t+1,'WINDOW',0,''])
  ops=np.repeat(np.arange(B),cnt).tolist();rr.shuffle(ops)
  for b in ops:
   rows.append([len(rows),t+1,'GET',b+B*(nxt[b]%4),'']);nxt[b]+=1
 write(p/'workload.csv','index window operation key value_hex',rows)
 for arm in arms:
  plan=[]
  if arm!='none':
   m,rule=arm.split('-')
   for t,v in enumerate(preds[m]):
    assert np.isfinite(v).all()
    load=np.bincount(homes,weights=v,minlength=3)
    b=int(np.argmax(v if rule=='global' else np.where(homes==np.argmax(load),v,-np.inf)))
    load[homes[b]]=np.inf
    plan.append([t+1,b,int(np.argmin(load))])
  write(p/('plan-'+arm+'.csv'),'window bucket target',plan)
order=[]
for j in range(-1,6):
 for c in rng.sample(cases,len(cases)):
  for m in rng.sample(models+['none'],4):
   pair=[m+'-global',m+'-node']
   if (j+cases.index(c)+models.index(m) if m!='none' else 0)%2:pair.reverse()
   for arm in (['none'] if m=='none' else pair):
    order.append(dict(block=j,case=c,arm=arm,label=f'b{j+1}-{c}-{arm}'))
assert len(order)==196
cfg=dict(order=order,seed=seed,origin=origin,cases=cases,arms=arms,design="""January AIS proxies, same four regions and day 17 as prior hardware check. Minutes 840..855. Average 384 reads per minute across segment, largest remainder per minute, identical shuffled order. 256 buckets, home bucket mod 3, four 16-byte values each. Three forecast inputs at 5-minute lead. One slot per window, TTL one, 64 read batch, no coalescing. Global hottest vs hottest on highest predicted node, same least predicted other destination rule. Lowest index ties. No-action empty plan. Plans generated offline. Hardware test of executing plans only. One full warm-up then six randomised blocks with adjacent contrasts balanced 3 each way. Primary whole batch wall time (including common initialisation, reads, expiry and installation) global minus node averaged equally over four regions per block. Secondary read batch time for windows 1..16 plus installation, action counts, replica reads, comparison with no-copy. Pointwise 95% paired t intervals over six block differences, Holm across three primary contrasts. No claiming live inference, larger systems or independence of repeats.""")
(r/'main.json').write_text(json.dumps(cfg,indent=2))
with tarfile.open(r/'build.tgz','w:gz') as t:
 t.add(r/'source',arcname='.')
 for case in cases:
  for p in (r/case).glob('*.csv'):t.add(p,arcname=case+'/'+p.name)
x=(old/'run.py').read_text()
x=x[:x.index('def prepare_command')]+"""def prepare_command(row):
    f=build+'/'+row['case']
    cmd=[binary,'replay','--nodes','3','--buckets','256','--output-dir',dst+'/'+row['label'],'--trace',f+'/workload.csv','--policy','plan','--plan-file',f+'/plan-'+row['arm']+'.csv','--plan-ttl','1','--read-batch-size','64','--coalesce-reads','0']
    for i,ip in enumerate(ips):cmd+=['--endpoint',ip+':'+str(17800+i)]
    return cmd
"""+x[x.index('class Shell:'):]
x=x.replace("'--buckets','80'","'--buckets','256'").replace("['inputs/workload.csv','inputs/plan.json','forecast/forecasts.csv']","['workload.csv']+['plan-'+a+'.csv' for a in contract['arms']]")
(r/'run.py').write_text(x)
(r/'frozen.sha256').write_text(''.join(sha(r/f)+'  '+f+'\n' for f in ['setup.py','main.json','build.tgz','run.py']+[c+'/inputs.npz' for c in cases]))

