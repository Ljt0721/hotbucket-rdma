from util511 import *
import pandas as pd,numpy as np
pred=['persist','ridge','tree','lstm']
z=pd.concat([pd.read_csv(R/(c+'.csv')) for c in ['rnha','rprn']],ignore_index=True)
assert len(z)==27 and z.groupby('case').size().tolist()==[9,18]
rows=[];dec=[]
for c,g in [('rnha',z[z.case=='rnha']),('rprn',z[z.case=='rprn']),('pooled',z)]:
 print(c,g.life.value_counts().to_dict())
 for arm in pred+['oracle']:
  x=g[arm] if arm!='oracle' else g.life
  err=x-g.life
  act=x*g.relief*.317509>7.547636709876544
  rows.append(dict(case=c,arm=arm,n=len(g),mae=err.abs().mean(),rmse=np.sqrt((err*err).mean()),mean=x.mean(),min=x.min(),max=x.max(),copies=int(act.sum()),zero_copied=int(sum(act&(g.life==0))),full_copied=int(sum(act&(g.life==3)))))
  if c=='pooled':z['copy_'+arm]=act
write(R/'accuracy.csv',rows);z.to_csv(R/'opportunities.csv',index=False)
print(pd.DataFrame(rows).tail().round(3).to_string(index=False))
train=pd.read_csv(R/'reag.csv')
for c in ['reag','rnha','rprn']:
 for x in read(R/'raw'/(c+'-used.csv')):
  assert int(x['line'])>16384
a=set(pd.read_csv(R/'raw/reag-used.csv',dtype=str).key)
for c in ['rnha','rprn']:
 b=set(pd.read_csv(R/('raw/'+c+'-used.csv'),dtype=str).key)
 print(c,len(b),len(a&b))
print('train mse vs persistence',((3-train.life)**2).mean(),read(R/'loss.csv')[-1])
