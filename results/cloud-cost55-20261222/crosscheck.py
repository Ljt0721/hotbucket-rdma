"""Independent paired arithmetic using the live batch log (charges cancel)."""
import json,statistics as st,math,csv
from pathlib import Path
r=Path(__file__).resolve().parent
cfg=json.loads((r/'protocol.json').read_text())
live=(r/'progress.log').read_text().splitlines()
assert len(live)==len(cfg['order'])==154
values={}
for run,line in zip(cfg['order'],live):
    label,value,ok=line.split()
    assert label==run['label'] and ok=='failures=0'
    key=run['case'],run['delay'],run['arm'],run['block']
    assert key not in values
    values[key]=float(value.split('=')[1])
a=[]
for case in cfg['cases']:
 for delay in cfg['delays']:
    diffs=[values[case,delay,'off',i]-values[case,delay,'on',i] for i in range(6)]
    avg=st.mean(diffs);se=st.stdev(diffs)/math.sqrt(len(diffs))
    lo=avg-2.570581835636314*se;hi=avg+2.570581835636314*se
    print(case,delay,round(avg,2),round(lo,2),round(hi,2))
    a.append(dict(case=case,delay=delay,mean=avg,lo=lo,hi=hi,drop_one_min=min((sum(diffs)-x)/5 for x in diffs),drop_one_max=max((sum(diffs)-x)/5 for x in diffs)))
with (r/'live-check.csv').open('w',newline='') as f:
 w=csv.DictWriter(f,fieldnames=a[0].keys());w.writeheader();w.writerows(a)
if (r/'summary.csv').exists():
    for row,check in zip(csv.DictReader((r/'summary.csv').open()),a):
        assert (row['case'],int(row['delay']))==(check['case'],check['delay'])
        assert all(abs(float(row[j])-check[k])<1.e-5 for j,k in [('diff_ms','mean'),('lo','lo'),('hi','hi')])
    print('All ten contrasts independently matched the live record.')

