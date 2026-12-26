from pathlib import Path
from collections import Counter,defaultdict
import statistics as st,csv,json,sys,hashlib
R=Path(__file__).resolve().parent
P=R.parent/'cloud-payload56'
sys.path.insert(0,str(R/'auditlib'))
from analyze_shared_model_kv import shared_choice,reproject_read_loads
def read(p):return list(csv.DictReader(p.open(newline='')))
def write(p,rows,fields=None):
 with p.open('w',newline='') as f:
  w=csv.DictWriter(f,fieldnames=fields or list(rows[0]));w.writeheader();w.writerows(rows)
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def js(p):return json.loads(p.read_text())
def save(p,x):p.write_text(json.dumps(x,indent=2))
def loadcase(p):
 wins=[];pred={}
 for z in read(p/'inputs/workload.csv'):
  if z['operation']=='WINDOW':assert int(z['window'])==len(wins);wins.append([])
  elif wins:wins[-1].append((z['operation']=='GET',int(z['key'])%80))
  else:assert z['operation']=='CREATE'
 for z in read(p/'forecast/forecasts.csv'):
  t=int(z['window']);assert t not in pred;pred[t]=z
 return wins,pred
def learn():
 data=[]
 for case in ['persistent','transient']:
  wins,pred=loadcase(P/case)
  for t,v in pred.items():
   b=int(v['bucket']);start=sum(x.count((True,b)) for x in wins[:t])
   repeat=all(w.count((True,b))>=20 for w in wins[t-2:t])
   n=0
   for get,k in (op for w in wins[t:t+3] for op in w):
    if k!=b:continue
    if not get:break
    n+=1
   hits=(n+start%2)//2
   data.append(dict(case=case,window=t,bucket=b,repeat=int(repeat),possible_reads=hits,ratio=min(1,hits/max(1e-12,1.5*float(v['predicted_gets'])))))
 write(R/'training.csv',data)
 priors=[st.mean(z['ratio'] for z in data if z['repeat']==i) for i in [0,1]]
 save(R/'prior.json',priors);print('development priors',priors)
def run(wins,pred,rule,plan,prior):
 batches=[]
 history=[[],[]];pending={};previous=Counter();cursor=Counter();live={};used={};actions=[];log=[];peak=0;charge=0;routes=[]
 for t,win in enumerate(wins):
  live={k:v for k,v in live.items() if t<v[0]+3}
  if t-3 in pending:
   b,j,start,expected=pending.pop(t-3)
   n=0
   for get,k in (op for w in wins[t-3:t] for op in w):
    if k!=b:continue
    if not get:break
    n+=1
   history[j].append(min(1,((start%2+n)//2)/max(1e-12,expected)))
  if t in pred and rule!='none':
   f=pred[t];b=int(f['bucket']);charge+=float(f['prediction_ms'])
   j=int(previous[b]>=20 and gets[b]>=20)
   pending[t]=(b,j,cursor[b],1.5*float(f['predicted_gets']))
   h=history[j][-8:];n=len(h);weight=1.
   if rule=='two':weight=j
   if rule=='reuse' and n>=3:weight=st.mean(h)
   if rule in ('prior','joint'):weight=(3*prior[j]+sum(h))/(3+n)
   projected=reproject_read_loads(gets,counts,[z in live for z in range(80)],3)
   best=shared_choice(plan,[f],gets,puts,projected,writes,live)
   accept=bool(best and best['benefit']*weight>plan['copy_cost_ms'])
   relief=0;estimate=0.
   if rule in ('peak','joint','net') and best:
    parity=cursor[b]
    for batch in batches:
     base=[0]*3;split=[0]*3
     for k,node in batch:
      if k==b:
       base[b%3]+=1;split[best['target'] if parity%2 else b%3]+=1;parity+=1
      else:base[node]+=1;split[node]+=1
     relief+=max(base)-max(split)
    if rule=='net':
     a,d,e=net_model['coef']
     estimate=net_model['intercept']+a*best['benefit']+d*relief+e*j
     accept=estimate>0
    else:accept=accept and relief*plan['read_cost_ms']*3>plan['copy_cost_ms']
   if accept:
    live[b]=(t,best['target']);actions.append([t,b,best['target']]);used[t]=0
   log.append(dict(estimate=estimate,relief=relief,window=t,bucket=b,repeat=j,samples=n,weight=weight,benefit=best['benefit'] if best else 0,accepted=int(accept)))
  if t:previous=gets
  gets=[0]*80;puts=[0]*80;counts=[[0]*3 for _ in range(80)];writes=[0]*3;load=[0]*3
  batches=[]
  for get,b in win:
   node=b%3
   if not get:
    peak+=max(load);load=[0]*3;live.pop(b,None);puts[b]+=1;writes[node]+=1;continue
   if sum(load)==32:peak+=max(load);load=[0]*3
   if b in live and cursor[b]%2:
    born,node=live[b];used[born]+=1
   if not sum(load):batches.append([])
   batches[-1].append((b,node))
   cursor[b]+=1;gets[b]+=1;counts[b][node]+=1;load[node]+=1;routes.append(node)
  peak+=max(load)
 return dict(actions=actions,peak=peak,charge=charge,log=log,used=used,routes=routes)
arms=['none', 'gate', 'net', 'prior', 'peak', 'joint']
net_model=js(R/'model.json')
