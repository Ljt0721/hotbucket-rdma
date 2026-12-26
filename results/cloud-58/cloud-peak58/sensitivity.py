from method import *
d=R/'main'
cfg=js(R/'main.json')
old=(R/'interruption/progress.log').read_text().splitlines()
assert len(old)==255 and old==(d/'progress.log').read_text().splitlines()[:255]
for role in ['coord','a','b','c']:
 assert (d/(role+'-ready.log')).read_bytes()==(d/(role+'-resume-ready.log')).read_bytes()
for role in 'abc':assert 'removed' in (d/(role+'-cleanup.log')).read_text()
a=read(d/'live.csv')
if (d/'runs.csv').exists():
 for x,y in zip(a,read(d/'runs.csv')):
  assert x['label']==y['label'] and abs(float(x['total_ms'])-float(y['total_ms']))<1e-5
v={(x['case'],x['arm'],int(x['block'])):float(x['total_ms']) for x in a}
rows=[]
for k in ['gate','none','prior','two']:
 diffs=[st.mean(v[c,k,i]-v[c,'peak',i] for c in cfg['cases'][:6]) for i in range(6)]
 for n,critical in [(6,2.570581835636314),(5,2.7764451051977987)]:
  mean=st.mean(diffs[:n]);half=critical*st.stdev(diffs[:n])/n**.5
  rows.append(dict(comparator=k,blocks=n,mean=mean,lo=mean-half,hi=mean+half))
write(d/'sensitivity.csv',rows)
print(rows[:2])
