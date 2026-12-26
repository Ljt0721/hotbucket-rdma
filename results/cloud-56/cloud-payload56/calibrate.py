from pathlib import Path
import json,statistics as st,csv,hashlib
r=Path(__file__).resolve().parent
cfg=json.loads((r/'cal.json').read_text())
rates={}
for case in cfg['cases']:
 for k in cfg['sizes']:
  v={'read':[],'write':[],'copy':[]}
  for row in cfg['order']:
   if row['case']!=case or row['kib']!=k:continue
   p=r/'cal'/case/'runs'/row['label']
   for z in csv.DictReader((p/'rpc.csv').open()):
    if 1000000000<=int(z['key'])<1000000080:continue
    op=z['operation']
    if op in ['CREATE','UPDATE','DELETE','GET_PRIMARY']:v['read' if op=='GET_PRIMARY' else 'write'].append(float(z['rpc_ms']))
   for z in csv.DictReader((p/'events.csv').open()):
    assert int(z['copied_message_bytes'])>k*1024
    v['copy'].append(float(z['elapsed_ms']))
  rates[case+str(k)]={a:st.median(b) if b else rates['persistent'+str(k)][a] for a,b in v.items()}
  print(case,k,rates[case+str(k)],len(v['copy']))
p=r/'rates.json'
with p.open('x') as f:json.dump(rates,f,indent=2)
with (r/'frozen.sha256').open('a') as f:print(hashlib.sha256(p.read_bytes()).hexdigest(),' rates.json',file=f)

