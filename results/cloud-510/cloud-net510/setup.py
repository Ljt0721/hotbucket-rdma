from labels import *
import random,shutil,tarfile,difflib
r=R;p=r.parent/'cloud-joint59'
assert not (r/'main').exists()
for line in (r/'fit.sha256').read_text().splitlines():
 h,k=line.split();assert sha(r/k)==h
for k in ['source','auditlib']:
 shutil.copytree(p/k,r/k,dirs_exist_ok=True,ignore=shutil.ignore_patterns('__pycache__'))
for k in ['rates56.json','prior.json','control.json','forecast.json','lstm.pt','verify_batches.py','run.py','deploy.py']:
 shutil.copyfile(p/k,r/k)
cases=[a+str(i) for a in ['reag','rnha','rprn'] for i in [2,3]]
for c in cases:
 src=r.parent/'cloud-cold57'/'offline'/c[-1]/(c[:-1]+'80')
 for k in ['inputs','forecast']:shutil.copytree(src/k,r/c/k,dirs_exist_ok=True)
arms=['none','gate','net','prior','peak','joint']
seed=510123;g=random.Random(seed);orders={};order=[]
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
model=js(r/'model.json')
f=r/'source/rdma/rdma_kv_main.cpp'
orig=f.read_text()
s=orig.replace('const bool peak_mode=joint','const bool direct=q.admission=="net";\n            double net_prediction=0.;\n            const bool peak_mode=direct || joint')
s=s.replace('sample_count=0;relief=0;', 'sample_count=0;relief=0;net_prediction=0.;')
s=s.replace('if(relief*q.rule.read_ms', '''if(direct){
                                        net_prediction=(%s)+(%s)*decision.benefit_ms+(%s)*relief+(%s)*group;
                                        decision.apply=net_prediction>0.;
                                    } else if(relief*q.rule.read_ms'''%tuple([model['intercept']]+model['coef']))
s=s.replace(r'weight,samples,relief\n',r'weight,samples,relief,net_prediction_ms\n').replace("<< sample_count << ',' << relief", "<< sample_count << ',' << relief << ',' << net_prediction")
assert s.count('net_prediction')==6
f.write_bytes(s.encode())
(r/'net.diff').write_text(''.join(difflib.unified_diff(orig.splitlines(True),s.splitlines(True))))
with tarfile.open(r/'build.tgz','w:gz') as t:
 t.add(r/'source',arcname='.')
 for c in cases:
  for k in ['inputs/workload.csv','inputs/plan.json','forecast/forecasts.csv']:t.add(r/c/k,arcname=c+'/'+k)
s=(p/'method.py').read_text().split('arms=')[0].replace("('peak','joint')","('peak','joint','net')").replace('   relief=0','   relief=0;estimate=0.').replace("    accept=accept and relief", """    if rule=='net':
     a,d,e=net_model['coef']
     estimate=net_model['intercept']+a*best['benefit']+d*relief+e*j
     accept=estimate>0
    else:accept=accept and relief""").replace('log.append(dict(relief','log.append(dict(estimate=estimate,relief')
(r/'method.py').write_text(s+'arms='+repr(arms)+"\nnet_model=js(R/'model.json')\n")
for filename in ['collect.py','preflight.py','audit.py','live.py']:
 s=(p/filename).read_text().replace('cloud-joint59','cloud-net510').replace('3024','2268').replace('==336','==252')
 if filename=='audit.py':s=s.replace("  assert int(a['relief'])","  assert abs(float(a['net_prediction_ms'])-b['estimate'])<.000002\n  assert int(a['relief'])")
 if filename=='live.py':s=s.replace("i,'joint'","i,'net'").replace("'peak','two'","'peak','joint'").replace("else ['prior']","else ['gate']")
 (r/filename).write_text(s)
files=['setup.py','main.json','rates56.json','prior.json','build.tgz','net.diff','method.py','audit.py','run.py','forecast.json','control.json','deploy.py','collect.py','lstm.pt','preflight.py','verify_batches.py','live.py','fit.sha256']
(r/'frozen.sha256').write_text((r/'fit.sha256').read_text()+''.join(sha(r/k)+'  '+k+'\n' for k in files))
