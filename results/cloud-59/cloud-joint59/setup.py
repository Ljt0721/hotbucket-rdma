from pathlib import Path
import shutil,hashlib,random,tarfile,json,difflib
from collections import Counter
r=Path(__file__).resolve().parent
p=r.parent/'cloud-peak58'
assert not (r/'main').exists()
for k in ['source','auditlib']:
 shutil.copytree(p/k,r/k,dirs_exist_ok=True,ignore=shutil.ignore_patterns('__pycache__'))
for k in ['rates56.json','prior.json','control.json','forecast.json','lstm.pt','verify_batches.py']:
 shutil.copyfile(p/k,r/k)
cases=json.loads((p/'main.json').read_text())['cases']
for c in cases:
 for k in ['inputs','forecast']:shutil.copytree(p/c/k,r/c/k,dirs_exist_ok=True)
arms=['none','gate','two','prior','peak','joint']
seed=590123;g=random.Random(seed);orders={};order=[]
for c in cases:
 a=g.sample(arms,6)
 v=[[a[(i+j)%6] for j in (0,1,5,2,4,3)] for i in range(6)]
 assert all(set(z)==set(a) for z in zip(*v))
 assert len(set((x,y) for z in v for x,y in zip(z,z[1:])))==30
 g.shuffle(v);orders[c]=v
for b in range(-1,6):
 for c in g.sample(cases,len(cases)):
  for a in (g.sample(arms,6) if b<0 else orders[c][b]):
   order.append(dict(case=c,arm=a,block=b,label=f'b{b+1}-{c}-{a}'))
(r/'main.json').write_text(json.dumps(dict(seed=seed,order=order,cases=cases,arms=arms),indent=2))
f=r/'source/rdma/rdma_kv_main.cpp'
orig=f.read_text()
s=orig.replace('const bool peak_mode=', 'const bool joint=q.admission=="joint";\n            const bool peak_mode=joint || ').replace('const bool adapting=', 'const bool adapting=joint || ')
s=s.replace('++cursor[bucket];','if(!adapting) ++cursor[bucket];')
s=s.replace('if(q.admission=="prior")','if(joint || q.admission=="prior")').replace('} else if(peak_mode){','}\n                            if(peak_mode){').replace('} else admission_weight=static_cast<double>(group);','} else if(!adapting) admission_weight=static_cast<double>(group);')
assert s.count('if(!adapting)')==2 and s.count('joint ||')==3
f.write_bytes(s.encode())
(r/'joint.diff').write_text(''.join(difflib.unified_diff(orig.splitlines(True),s.splitlines(True))))
with tarfile.open(r/'build.tgz','w:gz') as t:
 t.add(r/'source',arcname='.')
 for c in cases:
  for k in ['inputs/workload.csv','inputs/plan.json','forecast/forecasts.csv']:t.add(r/c/k,arcname=c+'/'+k)
s=(p/'method.py').read_text().split('arms=')[0].replace("rule=='prior'","rule in ('prior','joint')").replace("rule=='peak'","rule in ('peak','joint')")
(r/'method.py').write_text(s+'arms='+repr(arms)+'\n')
for filename in ['deploy.py','run.py','collect.py','preflight.py','audit.py']:
 s=(p/filename).read_text().replace('cloud-peak58','cloud-joint59').replace('==2520','==3024').replace('2520 matching','3024 matching').replace('==280','==336').replace('==35','==42').replace("['prior','reuse']","['prior','joint']")
 if filename=='run.py':
  s=s.replace("'ConnectTimeout=10'","'ConnectTimeout=14','-o','ConnectionAttempts=5'").replace('grep -q kv_server_ready {log} && break','grep -q kv_server_ready {log} 2>/dev/null && break')
 if filename=='deploy.py':s=s.replace("'BatchMode=yes'","'BatchMode=yes','-o','ConnectTimeout=15','-o','ConnectionAttempts=5'")
 (r/filename).write_text(s)
files=['protocol.md','setup.py','main.json','rates56.json','prior.json','build.tgz','joint.diff','method.py','audit.py','run.py','forecast.json','control.json','deploy.py','collect.py','lstm.pt','preflight.py','verify_batches.py']
(r/'frozen.sha256').write_text(''.join(hashlib.sha256((r/k).read_bytes()).hexdigest()+'  '+k+'\n' for k in files))
