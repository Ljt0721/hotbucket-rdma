"""Post hoc local effect of a single copy, holding the remaining observed routes fixed.
Never feeds a decision. Only read-only CDN cases. Not a timing model.
"""
from method import *
d=R/'main';out=[]
for c in js(R/'main.json')['cases'][:6]:
 p=d/c/'runs'/('b1-'+c+'-peak')
 rates=js(R/'rates56.json')['twitter-b1024']
 batches=defaultdict(list)
 for op in read(p/'operations.csv'):
  if op['operation']=='GET':
   batches[int(op['read_batch'])].append((int(op['window']),int(op['key'])%80,int(op['node'])))
 for q in read(p/'decisions.csv'):
  if float(q['estimated_benefit_ms'])<=0:continue
  t,b,target=map(int,(q['window'],q['bucket'],q['target']))
  def delta(first,last):
   n=sum(k==b for batch in batches.values() for w,k,_ in batch if w<t)
   gain=0
   for batch in batches.values():
    if not first<=batch[0][0]<last:continue
    home=[0]*3;split=[0]*3
    for w,k,node in batch:
     if k==b:
      home[b%3]+=1;split[target if n%2 else b%3]+=1;n+=1
     else:home[node]+=1;split[node]+=1
    gain+=max(home)-max(split)
   return gain
  prev=delta(t-1,t);assert prev==int(q['relief'])
  assert int(q['applied'])==int(prev*3*rates['read']>rates['copy'])
  next3=delta(t,t+3)
  out.append(dict(case=c,window=t,bucket=b,target=target,accepted=q['applied'],previous=prev,projected=3*prev,following=next3,model_net_ms=next3*rates['read']-rates['copy']))
write(d/'diagnostic.csv',out)
print(len(out),'positive proposals checked')

