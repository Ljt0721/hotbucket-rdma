"""Check raw decisions, matching historical schedules, order, and timing from separate sources."""
from method import *
import math
d=R/'main';cfg=js(R/'main.json')
observed=read(d/'observed.csv');runs=read(d/'runs.csv')
assert len(observed)==len(runs)==336
live=read(d/'live.csv')
before={(z['case'],z['arm']):z['actions'] for z in read(R/'previous.csv')}
results=[];data=[];orders=[]
for x,o,v in zip(runs,observed,live):
 assert o['label']==x['label']==v['label']
 assert abs(float(x['total_ms'])-float(v['total_ms']))<.00001
 assert int(o['routed'])==int(x['batch_peak'])
 if x['arm']!='joint':
  assert x['actions']==before[x['case'],x['arm']]
 if x['block']=='-1' or x['arm']!='joint':continue
 c=x['case']
 rates=js(R/'rates56.json')[(c if c in ['persistent','transient'] else 'twitter-b')+'1024']
 p=d/c/'runs'/x['label']
 for a in read(p/'decisions.csv'):
  if float(a['estimated_benefit_ms'])<=0:
   assert int(a['applied'])==0
   continue
  cost=rates['copy']
  reuse=float(a['estimated_benefit_ms'])*float(a['weight'])-cost
  relief=3*rates['read']*int(a['relief'])-cost
  assert abs(reuse)>.001 and abs(relief)>.001
  k='keep' if min(reuse,relief)>0 else ('both' if max(reuse,relief)<=0 else ('prior' if reuse<=0 else 'peak'))
  assert int(a['applied'])==int(k=='keep')
  data.append(dict(case=c,block=x['block'],window=a['window'],bucket=a['bucket'],target=a['target'],prior_margin=reuse,peak_margin=relief,decision=k))
write(d/'veto.csv',data)
for c in cfg['cases']:
 matrix=[[x['arm'] for x in runs if x['case']==c and int(x['block'])==i] for i in range(6)]
 assert all(sorted(z)==sorted(arms) for z in list(zip(*matrix))+matrix)
 assert len({(a,b) for z in matrix for a,b in zip(z,z[1:])})==30
 sel=[v for v in data if v['case']==c]
 counts=[Counter(v['decision'] for v in sel if int(v['block'])==i) for i in range(6)]
 assert all(k==counts[0] for k in counts)
 results.append(dict(case=c,**{k:counts[0][k] for k in ['keep','prior','peak','both']}))
 for i,z in enumerate(matrix):orders.append(dict(case=c,block=i,**{'position'+str(j+1):a for j,a in enumerate(z)}))
write(d/'balance.csv',orders);write(d/'veto-counts.csv',results)
for role in 'abc':assert 'removed' in (d/(role+'-cleanup.log')).read_text()
for role in ['coord','a','b','c']:assert 'state ACTIVE' in (d/(role+'-ready.log')).read_text()
print('Schedule, decisions, logs, time and action checks passed')
print(results)
