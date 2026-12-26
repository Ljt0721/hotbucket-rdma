from pathlib import Path
import re,itertools
import numpy as np,pandas as pd
from scipy.stats import t
r=Path(__file__).parent
log=Path('cloud/logs/bf_gate4_scenarios_v4_20261211-013533.log').read_text(encoding='utf8')
ev=pd.read_csv(r/'ewma_eval.csv')
v=pd.read_csv(r/'ewma_val.csv')
res=[];tests=[];nets=[]
signs=np.array(list(itertools.product([-1,1],repeat=10)))
for H in [1,5,10,20,60,120]:
 a=pd.read_csv(r/f'base{H}.csv').set_index('s')
 q=a.query('split=="EVALUATION"')
 b=a.query('split=="VALIDATION"')
 assert len(q)==len(b)==10 and set(q.index)==set(range(50,60))
 assert np.allclose(a['ridge_nb1'],a.ridge_old,atol=1e-11,rtol=0)
 assert np.allclose(q.ewma,ev.query('H==@H').rw,atol=1e-11,rtol=0)
 m=v.query('H==@H').groupby('alpha')[['ro','rw']].mean()
 assert m.ro.idxmax()==m.rw.idxmax()==.5
 for k in [.1,.5,.9]:assert abs(m.rw[k]-b['ewma'+str(k)].mean())<1e-11
 text=log.split(f'lead time H = {H} windows')[1].split('####### lead time')[0]
 ls=re.findall(r'LSTM hidden=(\d+) layers=(\d+).*?val_gate_rw\(N=16\)=([.\d]+)',text)
 selected=re.search('selected on validation: hidden=(\d+) layers=(\d+)',text).groups()
 assert len(ls)==3
 for h,l,y in ls:
  nets.append([H,h,l,y,(h,l)==selected])
  if (h,l)==selected:assert abs(float(y)-b.lstm.mean())<=.000051
 res.append(dict(H=H,minutes=H/2,alpha=q.ewma_choice.iloc[0],penalty=q.ridge_nb_choice.iloc[0],ewma=q.ewma.mean()*100,ridge=q.ridge_nb.mean()*100,old_ridge=q.ridge_old.mean()*100,lstm=q.lstm.mean()*100,change_pp=(q.ridge_nb-q.ridge_old).mean()*100))
 for name in ['ewma','ridge_nb']:
  y=100*(q.lstm-q[name]);avg=y.mean();h=t.ppf(.975,9)*y.sem()
  tests.append(dict(H=H,baseline=name,delta_pp=avg,lo=avg-h,hi=avg+h,wins=(y>0).sum(),p=np.mean(abs(signs@y.values/10)>=abs(avg)-1e-10)))
pd.DataFrame(nets,columns=['H','hidden','layers','logged_val_rw_rounded','selected']).to_csv(r/'network.csv',index=False)
pd.DataFrame(res).to_csv(r/'summary.csv',index=False)
x=pd.DataFrame(tests);p=x.p.sort_values();x['holm']=(p*np.arange(12,0,-1)).cummax().clip(upper=1)
x.to_csv(r/'tests.csv',index=False)
print(pd.DataFrame(res).round(5).to_string(index=False));print(x.round(4).to_string(index=False))
