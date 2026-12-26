from labels import *
import numpy as np
d=R/'main'
cfg=js(R/'main.json')
train=read(R/'train.csv')
assert set(v['case'] for v in train).isdisjoint(cfg['cases'])
model=js(R/'model.json');price=js(R/'rates56.json')['twitter-b1024']['copy']
test=labels(R,'test')
def features(x):return [float(x[k]) for k in ['gross','relief','repeat']]
X=np.array([features(v) for v in train]);y=np.array([float(v['mean_ms']) for v in train])
Z=(X-X.mean(0))/X.std(0)
beta=np.linalg.lstsq(np.vstack([Z,np.sqrt(3)*np.eye(3)]),np.r_[y-y.mean(),[0.]*3],rcond=None)[0]
def score(x):return model['intercept']+np.dot(model['coef'],features(x))
for v in test:
 v.update(net=score(v),constant=model['mean'],analytical=v['gross']-price)
 assert abs(v['net']-(y.mean()+((features(v)-X.mean(0))/X.std(0))@beta))<1e-9
write(R/'test.csv',test)
accuracy=[]
for k in ['net','constant','analytical']:
 error=np.array([v[k]-v['mean_ms'] for v in test])
 accuracy.append(dict(model=k,n=len(test),mae=np.abs(error).mean(),rmse=np.sqrt((error**2).mean()),correct=sum((v[k]>0)==(v['mean_ms']>0) for v in test),positive=sum(v['mean_ms']>0 for v in test)))
print(accuracy)
write(d/'accuracy.csv',accuracy)
records=read(d/'runs.csv');batches=read(d/'observed.csv');live=read(d/'live.csv')
assert len(records)==len(batches)==len(live)==252
for r,b,l in zip(records,batches,live):
 assert r['label']==b['label']==l['label'] and int(b['routed'])==int(r['batch_peak'])
 assert abs(float(l['total_ms'])-float(r['total_ms']))<1e-5
orders=[]
for c in cfg['cases']:
 mat=[[v['arm'] for v in records if int(v['block'])==i and v['case']==c] for i in range(6)]
 assert all(set(z)==set(cfg['arms']) for z in list(zip(*mat))+mat)
 assert len({(a,b) for z in mat for a,b in zip(z,z[1:])})==30
 for i,z in enumerate(mat):orders.append(dict(case=c,block=i,**{'position'+str(j+1):a for j,a in enumerate(z)}))
write(d/'balance.csv',orders)
for role in 'abc':assert 'removed' in (d/(role+'-cleanup.log')).read_text()
for role in ['coord','a','b','c']:assert 'state ACTIVE' in (d/(role+'-ready.log')).read_text()
print('Model, schedules, timing and audit checks passed')

