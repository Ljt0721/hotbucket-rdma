"""Exploratory base v4 N16. Ridge history sensitivity. Compare 8 raw observations to 8 x 15-window means. Percentages."""
import os
os.environ['OPENBLAS_NUM_THREADS']='2'
os.environ['MKL_NUM_THREADS']='2'
import sys,time,re
from pathlib import Path
import numpy as np,pandas as pd
out=Path(__file__).resolve().parent
src=Path('cloud/battlefield/bf_gate4.py').resolve()
code=src.read_text(encoding='utf8').split('def verdict')[0].replace('import torch, torch.nn as nn;','raise ImportError;')
g={'__file__':str(src)}
exec(code,g)
start=max(map(g['first_target'],g['LEADS']))
assert start==239
rows=[]
for H in [20,60,120]:
 g['STEP']=lambda h:15 if h==20 else 1
 print('start',H,time.ctime(),flush=True)
 log=pd.read_csv('cloud/logs/bf_gate4_scenarios_v4_H%d.csv'%H).query('N==16').set_index('scenario')
 X2=np.zeros((73,73));Y2=np.zeros(73)
 for s in range(40):
  x,_=g['load_both'](s);g['_cache'].clear()
  F=g['feat_H'](x,H);Y=g['relog'](x)
  for a in range(g['first_target'](H),len(x),256):
   ts=range(a,min(a+256,len(x)))
   A=np.ones((len(ts)*256,73));A[:,:72]=g['windows_X'](F,ts,H).reshape(-1,72)
   X2+=A.T@A;Y2+=A.T@Y[a:a+len(ts)].reshape(-1)
  if s%10==9:print('fit',s,time.ctime(),flush=True)
 np.savez(out/f'gram{H}.npz',xx=X2,xy=Y2)

 w=np.linalg.solve(X2+np.eye(73),Y2)
 for s in range(50,60):
  x,y=g['load_both'](s);g['_cache'].clear()
  forecast=g['predictions'](x,H,.5,w,None,['ridge_nb'])['ridge_nb']
  val=g['score'](x,y,forecast,16,start)[1]*100
  orig=log.loc[s,'ridge_nb_rw']*100
  small,large=(orig,val) if H==20 else (val,orig)
  rows.append([H,s,small,large,large-small])
 d=pd.DataFrame(rows,columns=['H','scenario','short','long','long_minus_short'])
 d.to_csv(out/'history.csv',index=False)
 print(d.groupby('H').mean(),flush=True)
