from util511 import *
import itertools,random,shutil
assert not (R/'cal').exists()
g=random.Random(511123)
for k in ['control.json','forecast.json','rates56.json']:shutil.copyfile(P/k,R/k)
shutil.copytree(P/'auditlib',R/'auditlib',dirs_exist_ok=True,ignore=shutil.ignore_patterns('__pycache__'))
files=['protocol.md','prepare.py','util511.py','control.json','forecast.json','rates56.json','fit.py','build.py','run.py','deploy.py']
for phase in ['cal','main']:
 cases=[phase+str(i) for i in range(3)]
 arms=['none','always']+([] if phase=='cal' else ['analytic','ridge','tree','forest'])
 orders={};order=[]
 for i,c in enumerate(cases):
  root=R/c
  for sub in ['inputs','forecast']:(root/sub).mkdir(parents=True,exist_ok=True)
  a=g.sample(arms,len(arms))
  v=[[a[(k+j)%6] for j in (0,1,5,2,4,3)] for k in range(6)] if phase=='main' else [a,a[::-1]]*3
  g.shuffle(v);orders[c]=v
  ops=[];meta=[];pred=[]
  def op(w,o,b):
   ops.append(dict(index=len(ops),window=w,operation=o,key=b,value_hex=(hashlib.sha256(str(b).encode()).hexdigest()*4 if o=='CREATE' else '')))
  for b in range(80):op(0,'CREATE',b)
  cells=list(itertools.product(range(3),repeat=3));g.shuffle(cells)
  for j,(cost,skew,dur) in enumerate(cells):
   mib=[0,1,4][cost];s=([12,18,24] if phase=='cal' else [14,18,22])[skew]
   duration=[0,1,3][dur];home=(cost+skew+dur+i)%3
   b=9*cost+3*skew+home;target=(home+1)%3;w=j*4
   meta.append(dict(case=c,window=w+1,bucket=b,home=home,target=target,mib=mib,load=s,duration=duration))
   pred.append(dict(window=w+1,bucket=b,predicted_gets=24,confidence=1,prediction_ms=0))
   for z in range(4):
    op(w+z,'WINDOW',0)
    for _ in range(2):
     hot=z<=duration
     keys=[b]*12 if hot else []
     for offset,n in enumerate([s-12,(32-s)//2,(32-s)//2] if hot else [10,11,11]):
      keys.extend(30+(home+offset)%3+3*g.randrange(16) for h in range(n))
     assert len(keys)==32
     g.shuffle(keys)
     for key in keys:op(w+z,'GET',key)
  assert len({m['bucket'] for m in meta})==27
  write(root/'inputs/workload.csv',ops);write(root/'forecast/forecasts.csv',pred);write(root/'cells.csv',meta)
  save(root/'inputs/plan.json',dict(nodes=3,buckets=80,horizon=3,windows=108,workload_sha256=sha(root/'inputs/workload.csv')))
  files.extend(c+'/'+k for k in ['inputs/workload.csv','inputs/plan.json','forecast/forecasts.csv','cells.csv'])
 for b in range(-1,6):
  for c in g.sample(cases,3):
   for a in (g.sample(arms,len(arms)) if b<0 else orders[c][b]):
    order.append(dict(case=c,arm=a,block=b,label=f'b{b+1}-{c}-{a}'))
 save(R/(phase+'.json'),dict(order=order,arms=arms,cases=cases))
 files.append(phase+'.json')
s=(P/'run.py').read_text().replace("root.name+'-build'","root.name+'-'+phase+'-build'").replace("root/'frozen.sha256'","root/(phase+'.sha256')").replace("root/'coordinator.bin'","root/(phase+'.bin')").replace("return cmd+['--pad-kib','1024']","return cmd")
(R/'run.py').write_text(s)
s=(P/'deploy.py').read_text().replace("dest='/root/'+r.name+'-build'","import sys\nphase=sys.argv[1];dest='/root/'+r.name+'-'+phase+'-build'").replace("r/'build.tgz'","r/(phase+'.tgz')").replace("r/'build.log'","r/(phase+'.log')").replace("r/'coordinator.bin'","r/(phase+'.bin')")
(R/'deploy.py').write_text(s)
freeze(R/'design.sha256',files)
print('design fixed')
