import csv
import hashlib
import json
import math
import random
import re
import shutil
import sys
import time
from collections import Counter
from datetime import datetime
from pathlib import Path

import numpy as np
import torch

root=Path(__file__).resolve().parent
repo=root.parent/'rdma-hotbucket-lstm'
pilot=root.parent/'cloud-improvement-20261208-v1'
transfer=root.parent/'cloud-residual-20261208-v1'
sys.path.insert(0,str(repo))
from ml.granularity_replay import count_workload,forecast_exports
from ml.replica_survival import features,make_network
from ml.shared_rule_forecasts import select_candidates,FIELDS
from ml.screen_forecasters import digest,write_json,csv_rows

torch.set_num_threads(1)
net=make_network('lstm',6,32).eval()
checkpoint=pilot/'lstm-32-32.pt'
net.load_state_dict(torch.load(checkpoint,weights_only=True,map_location='cpu'))
def nonneg(s):
    n=int(s)
    if n<0: raise ValueError('negative numeric field')
    return n
def latency(s):
    x=float(s)
    if not math.isfinite(x) or x<0: raise ValueError('invalid latency')
def parse(name,line):
    if name=='twitter':
        timestamp,key,keysize,size,client,op,ttl=line.split(',')
        if not key: raise ValueError('missing key')
        nonneg(keysize);nonneg(client);nonneg(ttl)
        # CAS requires a comparison token and outcome absent from the trace.
        if op=='cas':raise ValueError('unsupported valid operation CAS')
        return nonneg(timestamp),key,{'get':'GET','gets':'GET','add':'CREATE'}[op],1,nonneg(size)
    if name=='meta':
        t,k,ks,op,num,size,hits,ttl,tenant,sub=line.split(',')
        t,num,size,hits=map(nonneg,(t,num,size,hits))
        nonneg(ks);nonneg(ttl)
        if not re.fullmatch('[0-9a-fA-F]+',k) or not num or hits>num: raise ValueError('invalid key/count')
        op={'GET':'GET','GET_LEASE':'GET','SET':'SET','SET_LEASE':'SET','DELETE':'DELETE'}[op]
        return t,k,op,num,size
    if name=='wiki':
        t,k,kind,size,ms=line.split('\t')
        t,size=nonneg(t),nonneg(size)
        int(k)
        if ms and ms!='-': latency(ms)
        return t,k,'GET',1,size
    t,k,fmt,category,size,hit,terminal,ms=line.split()
    t=int(datetime.strptime(t,'%Y%m%d%H%M%S').strftime('%Y%m%d%H%M%S'))
    if not re.fullmatch('[0-9a-fA-F]+',k) or hit not in ('0','1'): raise ValueError('invalid photo/hit')
    latency(ms)
    return t,'/'.join((k,fmt,category)),'GET',1,nonneg(size)

from itertools import islice
source=repo/'third_party/cache-trace/samples/2020Mar/cluster001'
with source.open('rb') as stream: raw=b''.join(islice(stream,20001))
(root/'twitter.raw').write_bytes(raw)
write_json(root/'sources.json',dict(url='https://github.com/pelikan-io/cache-trace',file='samples/2020Mar/cluster001',full_sha256=digest(source),prefix_sha256=digest(root/'twitter.raw')))
names=['twitter']
cases=[name+'-'+letter for name in names for letter in 'ab']
models=['merged-no-action','merged-rw','physical-rw','physical-lstm']
order=[]
rng=random.Random(812091)
for block in range(-1,5):
    cells=[(c,m) for c in cases for m in models]
    rng.shuffle(cells)
    order.extend(dict(block=block,case=c,model=m,label=f'b{block+1}-{c}-{m}') for c,m in cells)
write_json(root/'protocol.json',dict(cases=cases,models=models,order=order,raw_start_lines=[1,10001],
    events_per_excerpt=8192,events_per_window=256,checkpoint_sha256=digest(checkpoint),
    projection='Unpaced ordered key-access replay. Stable 64-bit hash; 128-byte payload surrogate. Preload keys first encountered by GET. Meta expands op_count consecutively in published row order; lease and TTL semantics omitted. CDN requests read objects from origin regardless of CDN hit. Primary workload span from last preload RPC finish to last measured RPC finish plus exported predictor charge. Include full binary timings separately.'))
for name in names:
    lines=(root/(name+'.raw')).read_text(encoding='utf8').splitlines()
    valid=[];rejected=[];previous=None;duplicates=Counter(lines)
    for index,line in enumerate(lines,1):
        try:
            t,k,op,n,size=parse(name,line)
            # Preserve published order even across a timestamp reversal.
        except (ValueError,KeyError) as e:
            rejected.append(dict(line=index,reason=str(e)))
            continue
        previous=t
        valid.append(dict(line=index,t=t,key=k,op=op,n=n,size=size))
    csv_rows(root/(name+'-clean.csv'),valid)
    write_json(root/(name+'-quality.json'),dict(scanned=len(lines),valid=len(valid),quarantined=rejected,
        repeated_identical_rows_preserved=sum(n-1 for n in duplicates.values()),zero_sizes=sum(r['size']==0 for r in valid),
        sizes_bytes_percentiles=np.percentile([r['size'] for r in valid],[0,50,99,100]).tolist(),
        timestamp_reversals_preserved=sum(y['t']<x['t'] for x,y in zip(valid,valid[1:])),
        missing_fields_imputed=0, note='GETS uses GET; ADD uses conditional CREATE; CAS excluded as unsupported. Retain published order and extreme sizes. Payload standardized.'))
    for start,letter in [(1,'a'),(10001,'b')]:
        case=name+'-'+letter
        folder=root/case;inputs=folder/'inputs';inputs.mkdir(parents=True)
        seq=[];keymap={}
        for r in valid:
            if r['line']<start:continue
            k=r['key'];key=int.from_bytes(hashlib.sha256(k.encode()).digest()[:8],'big')
            if keymap.setdefault(key,k)!=k:raise ValueError('hash collision')
            seq.extend([(r,key)]*min(8192-len(seq),r['n']))
            if len(seq)==8192:break
        assert len(seq)==8192 and (letter=='b' or seq[-1][0]['line']<10001)
        first={}
        for r,k in seq:first.setdefault(k,r['op'])
        alive={k for k,v in first.items() if v=='GET'}
        rows=[]
        def add(w,op,key=0):
            v=hashlib.sha256(f'{key}-{len(rows)}'.encode()).hexdigest()*4 if op in ('CREATE','UPDATE') else ''
            rows.append(dict(index=len(rows),window=w,operation=op,key=key,value_hex=v))
        for k in sorted(alive):add(0,'CREATE',k)
        preload=len(rows)
        for i,(r,k) in enumerate(seq):
            w=i//256
            if i%256==0:add(w,'WINDOW')
            op=r['op']
            if op=='SET':
                op='UPDATE' if k in alive else 'CREATE';alive.add(k)
            elif op=='DELETE':alive.discard(k)
            elif op=='CREATE':alive.add(k)
            add(w,op,k)
        csv_rows(inputs/'workload.csv',rows)
        counts=count_workload(rows,80,32);np.savez_compressed(inputs/'offered_counts.npz',counts=counts)
        plan=json.loads((transfer/'transfer-a/inputs/plan.json').read_text())
        plan.update(scope=case,seed=None,windows=32,decision_windows=list(range(6,30)),models=['recent-window'],
            preload=preload,first_source_line=seq[0][0]['line'],last_source_line=seq[-1][0]['line'],
            unique_keys=len(first),op_counts=dict(Counter(r['op'] for r,k in seq)),workload_sha256=digest(inputs/'workload.csv'),
            counts_sha256=digest(inputs/'offered_counts.npz'))
        write_json(inputs/'plan.json',plan)
        forecast_exports(folder,repo/'results/gpu-runtime-2026-11-29/severe1024-models',plan,counts)
        out=folder/'forecasts/selected-model';out.mkdir(parents=True)
        with (out/'forecasts.csv').open('w',newline='') as f:
            writer=csv.DictWriter(f,fieldnames=FIELDS);writer.writeheader()
            for w in plan['decision_windows']:
                h=counts[w-6:w];bs=select_candidates(h)
                if not bs:continue
                tic=time.perf_counter()
                x,s=features(h[:,bs,:].transpose(1,2,0).copy())
                with torch.inference_mode():p=net(torch.from_numpy(x)).numpy()*s
                ms=(time.perf_counter()-tic)*1000
                for b,v in zip(bs,p):writer.writerow(dict(window=w,bucket=b,predicted_gets=float(v),confidence=1.,prediction_ms=ms))
        print(case,preload,plan['op_counts'])
shutil.copy2(transfer/'run.py',root/'run.py')
launch=(transfer/'launch.py').read_text().replace("['transfer-a','transfer-b']",repr(cases))
(root/'launch.py').write_text(launch)
