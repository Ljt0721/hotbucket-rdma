"""Second estimate from controller progress and exported charge files, used before comparing with paired audit."""
from method import *
d=R/'main'
conf=js(R/'main.json')
cost={c:sum(float(z['prediction_ms']) for z in read(R/c/'forecast/forecasts.csv')) for c in conf['cases']}
lines=(d/'progress.log').read_text().splitlines()
assert len(lines)==len(conf['order'])==336
a={};rows=[]
for x,line in zip(conf['order'],lines):
 k,m,ok=line.split()
 assert k==x['label'] and ok=='failures=0'
 c=x['case'];v=float(m.split('=')[1])+(0 if x['arm']=='none' else cost[c])
 a[c,x['block'],x['arm']]=v
 rows.append(dict(**x,total_ms=v))
write(d/'live.csv',rows)
for name,cs in [('cdn',conf['cases'][:6])]+[(c,[c]) for c in conf['cases']]:
 for arm in (['prior','gate','peak','two','none'] if name=='cdn' else ['prior']):
  diff=[st.mean(a[c,i,arm]-a[c,i,'joint'] for c in cs) for i in range(6)]
  mean=st.mean(diff);half=2.570581835636314*st.stdev(diff)/6**.5
  print(name,arm,*(round(v,4) for v in [mean,mean-half,mean+half]),sum(v>0 for v in diff))


