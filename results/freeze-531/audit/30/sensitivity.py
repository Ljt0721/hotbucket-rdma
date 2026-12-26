"""Exploratory base v4 N16. Three candidates per family on write-aware validation savings. Keep logged LSTM winner, no retraining. Scores as fractions. Lower numeric parameter wins exact ties."""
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
for H in [120,60,20,10,5,1]:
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
 ws={k:np.linalg.solve(X2+k*np.eye(73),Y2) for k in [1,10000,1000000]}
 rows=[]
 for split in ['VALIDATION','EVALUATION']:
  for s in log.query('split==@split').index:
   x,y=g['load_both'](s);g['_cache'].clear()
   row=dict(H=H,s=s,split=split,lstm=log.loc[s,'lstm_rw'],ewma_old=log.loc[s,'ewma_rw'],ridge_old=log.loc[s,'ridge_nb_rw'])
   for family,values in [('ewma',[0.1,0.5,0.9]),('ridge_nb',ws)]:
    for k in values:
     if split=='EVALUATION' and k!=chosen[family] and k!=(1 if family=='ridge_nb' else .5):continue
     p=g['predictions'](x,H,k,ws.get(k),None,[family])[family]
     row[family+str(k)]=g['score'](x,y,p,16,start)[1]
   rows.append(row)
  frame=pd.DataFrame(rows)
  if split=='VALIDATION':
   chosen={f:max(v,key=lambda k:frame[f+str(k)].mean()) for f,v in [('ewma',[0.1,0.5,0.9]),('ridge_nb',ws)]}
   print('validation',chosen,flush=True)
 for f,k in chosen.items():frame[f]=frame[f+str(k)];frame[f+'_choice']=k
 frame.to_csv(out/f'base{H}.csv',index=False)
 print('done',H,frame.tail(10)[['ewma','ridge_nb','lstm']].mean().tolist(),(frame.ewma_old-frame['ewma0.5']).abs().max(),(frame.ridge_old-frame.ridge_nb1).abs().max(),flush=True)
