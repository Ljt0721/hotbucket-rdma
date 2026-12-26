# Reconstruct batches from recorded IDs, independently of scheduling code.
from method import *
d=R/'main';rows=[]
for x in read(d/'runs.csv'):
 p=d/x['case']/'runs'/x['label']
 batches=defaultdict(list);success=0
 with (p/'operations.csv').open() as f:
  for a in csv.DictReader(f):
   if a['operation']=='GET':
    assert a['backend_get']=='1' and a['status'] in ['0','1']
    success+=int(a['status']=='0')
    batches[int(a['read_batch'])].append((int(a['window']),int(a['key'])%80,int(a['node']),float(a['elapsed_ms'])))
 peak=0;ms=0.;home=0
 for batch,ops in batches.items():
  assert 1<=len(ops)<=32 and len({(a[0],a[3]) for a in ops})==1
  h=max(Counter(a[1]%3 for a in ops).values())
  b=max(Counter(a[2] for a in ops).values())
  ms+=ops[0][3];peak+=b;home+=h
 qa=js(p/'audit.json')
 assert peak==int(x['batch_peak']) and sum(map(len,batches.values()))==qa['logical_gets']==qa['backend_gets']
 assert success==int(x['verified_gets']) and qa['logical_gets']-success==(4 if x['case'] in ['persistent','transient'] else 0)
 rows.append(dict(label=x['label'],case=x['case'],block=x['block'],arm=x['arm'],batches=len(batches),home=home,routed=peak,relief=home-peak,read_ms=ms))
write(d/'observed.csv',rows)
print(len(rows),'matched batch totals')


