from method import *
cfg=js(R/'main.json')
assert len(set(a['label'] for a in cfg['order']))==252
rows=[]
for c in cfg['cases']:
 w,f=loadcase(R/c);plan=js(R/c/'inputs/plan.json')
 price=js(R/'rates56.json')[(c if c in ['persistent','transient'] else 'twitter-b')+'1024']
 plan.update({k+'_cost_ms':v for k,v in price.items()})
 assert len(set((a['block'],a['arm']) for a in cfg['order'] if a['case']==c))==42
 for a in arms:
  z=run(w,f,a,plan,js(R/'prior.json'))
  for t in f:
   v=run(w[:t]+[[]],{k:v for k,v in f.items() if k<=t},a,plan,js(R/'prior.json'))
   assert v['log']==[x for x in z['log'] if x['window']<=t]
  rows.append(dict(case=c,arm=a,checks=len(f),copies=len(z['actions']),reads=sum(z['used'].values()),peak=z['peak'],actions=json.dumps(z['actions'])))
 print(c,[(v['arm'],v['copies'],v['peak']) for v in rows[-5:]])
write(R/'preflight.csv',rows)
print(sum(v['checks'] for v in rows))
