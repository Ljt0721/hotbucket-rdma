from method import *
import random,shutil
seed=571223;g=random.Random(seed)
sources=['reag','rnha','rprn']
cases=[s+str(k) for s in sources for k in [80,15]]+['persistent','transient']
orders={}
for c in cases:
 a=g.sample(arms,5);v=[a[j:]+a[:j] for j in range(5)]+[g.sample(arms,5)];g.shuffle(v);orders[c]=v
order=[]
for b in range(-1,6):
 for c in g.sample(cases,len(cases)):
  for a in (g.sample(arms,5) if b<0 else orders[c][b]):
   order.append(dict(case=c,arm=a,block=b,label=f'b{b+1}-{c}-{a}'))
assert len(order)==280
save(R/'main.json',dict(seed=seed,order=order,cases=cases,arms=arms))
shutil.copyfile(P/'provenance/lstm-seed42.pt',R/'lstm.pt')
shutil.copyfile(P/'rates.json',R/'rates56.json')
(R/'before-data.sha256').write_text(''.join(sha(R/f)+'  '+f+'\n' for f in ['protocol.md','method.py','prior.json','training.csv','main.json','freeze.py','rates56.json','lstm.pt']))

