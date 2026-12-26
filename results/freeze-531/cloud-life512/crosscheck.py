"""Independent post-run checks using source keys, requests and bucket-level routes."""
from util511 import *
from collections import Counter
import random,math,platform
import numpy,sklearn,torch,zstandard
save(R/'environment.json',dict(python=platform.python_version(),numpy=numpy.__version__,torch=torch.__version__,sklearn=sklearn.__version__,zstandard=zstandard.__version__))
d=R/'main'
costs=read(R/'calibration.csv');x=[float(z['install_ms']) for z in costs if z['mib']=='1']
assert len(x)==162 and abs(st.mean(x)-7.547636709876544)<1e-10
sets={}
for c in ('reag','rnha','rprn'):
 p=R/'raw'/(c+'-used.csv');s=read(p)
 assert all(int(a['stamp'])<=int(b['stamp']) for a,b in zip(s,s[1:]))
 sets[c]=set(z['key'] for z in s)
 assert sha(p.parent/(c+'.zst'))==js(p.parent/(c+'.json'))['sha256']
 ids=[int(hashlib.sha256(z['key'].encode()).hexdigest()[:16],16)%80 for z in s]
 wins=[Counter(ids[j:j+128]) for j in range(0,len(ids),128)]
 for z in read(R/(c+'.csv')):
  b=int(z['bucket']);w=int(z['window']);h=b%3
  t=ids[128*(w-1):w*128]
  assert t.count(b)>=10 and t.count(b)==max(Counter(t).values())
  u=min((sum(k%3==j for k in t),j) for j in range(3) if j!=h)[1]
  assert u==int(z['target'])
  delta=0
  for j in range(0,128,32):
   batch=t[j:j+32];before=Counter(k%3 for k in batch)
   delta+=max(before.values());n=batch.count(b)//2
   before[h]-=n;before[u]+=n;delta-=max(before.values())
  assert delta==int(z['relief'])
  assert int(z['life'])==sum(all(wins[w+i][b]>=10 for i in range(j)) for j in (1,2,3))
assert not sets['reag'] & (sets['rnha']|sets['rprn'])
q=[]
for c in ['rnha','rprn']:
 s=read(R/'raw'/(c+'-used.csv'))
 ids=[int(z['id'])%80 for z in s]
 for a in read(R/(c+'.csv')):
  w=int(a['window']);b=int(a['bucket'])
  n=ids[:128*w].count(b);follow=ids[128*w:128*(w+3)].count(b)
  q.append(dict(**a,following_reads=follow,expected_redirects=(follow+n%2)//2))
write(R/'reuse-check.csv',q)
for r in read(d/'runs.csv'):
 planned=[]
 for a in q:
  if a['case']!=r['case']:continue
  arm=r['arm']
  if arm=='always' or (arm!='none' and float(a[arm])*int(a['relief'])*.317509>st.mean(x)):planned.append(a)
 assert len(planned)==int(r['copies']) and sum(a['expected_redirects'] for a in planned)==int(r['reads'])
print('checked threshold, training and test labels, load, admission and replica reads')
