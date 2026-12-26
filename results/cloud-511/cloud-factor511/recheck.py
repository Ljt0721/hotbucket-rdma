"""Independently reconstruct local labels from fixed-width streams and integer nanoseconds."""
from util511 import *
from decimal import Decimal
phase=sys.argv[1]
assert phase in ('cal','main')
d=R/phase;cache={};counts=[]
def ns(v):return int(Decimal(v)*1000000)
for r in read(d/'runs.csv'):
 l=r['label'];c=r['case'];p=d/c/'runs'/l
 q=js(p/'audit.json')
 assert q['status']=='passed' and q['receiver_matched_rpcs']==int(r['rpcs'])
 with open(p/'rpc.csv') as f:
  rr=csv.DictReader(f)
  cold=[next(rr) for j in range(18)]
 assert sorted([(int(a['key']),int(a['bucket']),int(a['request_bytes'])) for a in cold if a['operation']=='CREATE' and a['status']=='0'])==[(10**9+j,j,80+1048576*(1 if j<18 else 4)) for j in range(9,27)]
 if int(r['block'])<0 or r['arm'] not in ('none','always'):continue
 ops=[x for x in read(p/'operations.csv') if x['operation']=='GET']
 assert len(ops)==6912
 es=read(p/'events.csv')
 for j in range(27):
  t=sum(ns(ops[j*256+k*32]['elapsed_ms']) for k in range(2,8))
  v=ns(es[j]['elapsed_ms']) if es else 0
  cache[c,4*j+1,int(r['block']),r['arm']]=(t,v)
for r in read(d/'pairs.csv'):
 key=r['case'],int(r['window']),int(r['block'])
 a,u=cache[key+('none',)];b,v=cache[key+('always',)]
 assert u==0 and v>0
 assert abs(float(r['net_ms'])-(a-b-v)/1e6)<1e-9
 counts.append(dict(case=key[0],window=key[1],block=key[2],none_ns=a,copy_ns=b,install_ns=v,saved_ns=a-b-v))
assert len(counts)==486
write(d/'reconstructed.csv',counts)
print(phase,len(counts),'reconstructed from operations and events, cold records checked')
