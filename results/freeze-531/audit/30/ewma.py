from pathlib import Path
import numpy as np,pandas as pd
import os
os.environ['OPENBLAS_NUM_THREADS']='1'
from threadpoolctl import threadpool_limits
th=threadpool_limits(limits=1)
src=Path('cloud/battlefield/bf_gate4.py').resolve()
g={'__file__':str(src)}
exec(src.read_text(encoding='utf8').split('def verdict')[0].replace('import torch, torch.nn as nn;','raise ImportError;'),g)
out=Path(__file__).parent
rows=[]
for s in range(40,50):
 x,y=g['load_both'](s);g['_cache'].clear()
 for k in [.1,.2,.3,.5,.7,.9]:
  sm=g['ewma_pred'](x,1,k)
  for H in g['LEADS']:
   a,b,_=g['score'](x,y,np.roll(sm,H-1,axis=0),16,239)
   rows.append(dict(s=s,H=H,alpha=k,ro=a,rw=b))
 print(s,flush=True)
v=pd.DataFrame(rows);v.to_csv(out/'ewma_val.csv',index=False)
a=v.groupby(['H','alpha'])[['ro','rw']].mean()
print(a.groupby(level=0).idxmax(),flush=True)
rows=[]
for H in g['LEADS']:
 k=a.loc[H].rw.idxmax()
 for s in range(50,60):
  x,y=g['load_both'](s);g['_cache'].clear()
  b=g['score'](x,y,g['ewma_pred'](x,H,k),16,239)[1]
  rows.append(dict(s=s,H=H,alpha=k,rw=b))
pd.DataFrame(rows).to_csv(out/'ewma_eval.csv',index=False)
