from method import *
import pandas as pd
d=R/'main';data=[]
lines=(d/'progress.log').read_text().splitlines();assert len(lines)==280
for x,line in zip(js(R/'main.json')['order'],lines):
 label,time,status=line.split()
 assert label==x['label'] and status=='failures=0'
 c=x['case'];q=0 if x['arm']=='none' else sum(float(v['prediction_ms']) for v in read(R/c/'forecast/forecasts.csv'))
 data.append(dict(**x,total_ms=float(time.split('=')[1])+q))
frame=pd.DataFrame(data);frame.to_csv(d/'live.csv',index=False)
p=frame[frame.block>=0].pivot(index=['case','block'],columns='arm',values='total_ms')
print(p.groupby(level='case').mean().round(3))
for w in ['80','15']:
 g=p.loc[[i for i in p.index if i[0].endswith(w)]].groupby(level='block').mean()
 for arm in ['gate','reuse','two','none']:
  x=g[arm]-g.prior
  print(w,arm,round(x.mean(),3),round(x.sem()*2.57058,3),x.round(2).tolist())

