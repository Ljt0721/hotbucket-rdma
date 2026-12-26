import csv,json,statistics as st,sys,hashlib
from pathlib import Path
def verify(name):
 r=Path('cloud-'+name+'56');d=r/'main'
 order=json.loads((r/'main.json').read_text())['order']
 runs=list(csv.DictReader((d/'runs.csv').open()))
 lines=(d/'progress.log').read_text().splitlines()
 assert len(runs)==len(order)==len(lines)
 values={}
 for a,b,line in zip(order,runs,lines):
  label,ms,fail=line.split()
  assert label==a['label']==b['label'] and fail=='failures=0'
  for k in a:assert str(a[k])==b[k]
  total=float(ms.split('=')[1])
  if name=='payload' and a['arm']!='none':
   total+=float(json.loads((r/a['case']/'forecast/metadata.json').read_text())['total_prediction_ms'])
  assert abs(float(b['total_ms'])-total)<.00001
  values[a['case'],a.get('kib',0),a['arm'],a['block']]=total
 def match(row,v):
  mean=st.mean(v);w=2.570581835636314*st.stdev(v)/(6**.5)
  for k,q in [('mean',mean),('lo',mean-w),('hi',mean+w)]:assert abs(q-float(row[k]))<.00001,(row,q)
  print(name,row.get('case',row.get('model')),row.get('kib',''),round(mean,3),round(w,3))
 for row in csv.DictReader((d/'summary.csv').open()):
  if name=='payload':
   c=row['case'];k=int(row['kib'])
   match(row,[values[c,k,'off',b]-values[c,k,'on',b] for b in range(6)])
  elif row['metric']=='total_ms':
   m=row['model']
   match(row,[st.mean(values[c,0,m+'-global',b]-values[c,0,m+'-node',b] for c in ['r2','r3','r6','r7']) for b in range(6)])
 if (d/'remote.sha256').exists():
  ref={f"{a['label']}/{a['file']}":a['sha256'] for a in csv.DictReader((d/'raw-files.csv').open())}
  actual={p:h for h,p in (line.split() for line in (d/'remote.sha256').read_text().splitlines())}
  assert actual==ref
  print(len(ref),'remote matches')
for s in sys.argv[1:]:verify(s)

