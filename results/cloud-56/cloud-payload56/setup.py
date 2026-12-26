from pathlib import Path
import random,shutil,hashlib,json,tarfile,csv,difflib
r=Path(__file__).resolve().parent
old=r.parent/'cloud-cost55-20261222'
cases=['persistent','transient','twitter-b']
sizes=[0,1024,4096]
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
from functools import partial;partial(shutil.copytree,dirs_exist_ok=True)(old/'source',r/'source')
p=r/'source/rdma/rdma_kv_main.cpp'
a=p.read_text()
b=a.replace('stress_ms','pad_kib').replace('--stress-ms','--pad-kib').replace('if(q.pad_kib) std::this_thread::sleep_for(std::chrono::milliseconds(q.pad_kib));','').replace('const auto batch_started = Clock::now();','''Require(q.pad_kib<=4096,"padding limit");
        if(q.pad_kib){
            std::vector<std::uint8_t> pad(q.pad_kib*1024,0x5a);
            for(std::size_t i=0;i<q.buckets;++i)
                Require(cluster.Create(1000000000ULL+i,pad)==KvStatus::Ok,"cold preload failed");
        }
        const auto batch_started = Clock::now();''')
assert 'sleep_for' not in b and 'cold preload' in b
p.write_bytes(b.encode())
(r/'change.diff').write_text(''.join(difflib.unified_diff(a.splitlines(True),b.splitlines(True))))
for case in cases:
 origin=(old if case!='twitter-b' else r.parent/'cloud-real-twitter-v1')/case
 dest=r/case
 from functools import partial;partial(shutil.copytree,dirs_exist_ok=True)(origin/'inputs',dest/'inputs')
 assert all(not 1000000000<=int(z['key'])<1000000080 for z in csv.DictReader((dest/'inputs/workload.csv').open()))
 from functools import partial;partial(shutil.copytree,dirs_exist_ok=True)(origin/'forecasts'/('recent-window' if case=='twitter-b' else 'survival-lstm'),dest/'forecast')
with tarfile.open(r/'build.tgz','w:gz') as t:
 t.add(r/'source',arcname='.')
 for case in cases:t.add(r/case,arcname=case)
shutil.copyfile(old/'deploy.py',r/'deploy.py')
rng=random.Random(562212)
arms=['none','off','on','low','high']
cells=[(c,d) for c in cases for d in sizes]
seq={}
for k in cells:
 a=arms.copy();rng.shuffle(a)
 seq[k]=[a[i:]+a[:i] for i in range(5)]+[rng.sample(arms,5)]
 rng.shuffle(seq[k])
for phase in ['cal','main']:
 order=[]
 for i in (range(3) if phase=='cal' else range(-1,6)):
  for case,d in rng.sample(cells,len(cells)):
   for arm in (['off'] if phase=='cal' else rng.sample(arms,5) if i<0 else seq[case,d][i]):
    order.append(dict(case=case,kib=d,block=i,arm=arm,label=f'{phase}{i+1}-{case}-{d}-{arm}'))
 cfg=dict(cases=cases,sizes=sizes,order=order,seed=562212,design="""No injected wait. Per bucket one extra cold record of 0 (absent), 1024 or 4096 KiB outside batch timer. All 80 buckets, disjoint keys. Same workload and frozen forecasts (survival LSTM for two synthetic traces, recent-window for reused Twitter B). Calibrate on three separate gate-off replays per cell before measuring. Use pooled median primary GET and mutation RPC time and median installation per cell. If no installs use same size persistent estimate. Use 0.5x, 1x, 1.5x estimate for low/on/high and 1x for off (always take best eligible) and no-action. One full warm-up then 6 measured complete blocks. Each cell all five arms, shuffled cyclic positions plus sixth random permutation. Restart 3 servers each run. Primary OFF minus ON charged batch time, secondary all arms vs no action. Pointwise paired t intervals and Holm across nine primary comparisons. No selection on results. Repeated traces not independent samples. Abort on error.""")
 (r/(phase+'.json')).write_text(json.dumps(cfg,indent=2))
x=(old/'run.py').read_text()
x=x.replace("dst = '/root/' + root.name","import sys\nphase=sys.argv[1];assert phase in ['cal','main']\ndst='/root/'+root.name+'-'+phase").replace("root/'protocol.json'","root/(phase+'.json')").replace('order=contract','out=root/phase;out.mkdir()\norder=contract')
x=x[:x.index('def prepare_command')]+'''def prepare_command(row):
    label=row['label'];case=row['case'];k=row['kib'];arm=row['arm']
    cmd=json.loads((base/'cloud-cost55-20261222/commands'/('b1-persistent-d0-'+('none' if arm=='none' else 'on')+'.json')).read_text())
    cmd[0]=binary
    def setarg(k,v):cmd[cmd.index('--'+k)+1]=str(v)
    setarg('trace',f'{build}/{case}/inputs/workload.csv');setarg('output-dir',dst+'/'+label)
    if arm!='none':
        setarg('forecast-file',f'{build}/{case}/forecast/forecasts.csv')
        setarg('gate-enabled',int(arm!='off'));del cmd[cmd.index('--stress-ms'):cmd.index('--stress-ms')+2]
    if phase=='main':
        cal=json.loads((root/'rates.json').read_text())[case+str(k)]
        for name,v in cal.items():setarg(name+'-cost-ms',v*({'low':.5,'high':1.5}.get(arm,1) if name=='copy' else 1))
    return cmd+['--pad-kib',str(k)]
'''+x[x.index('class Shell:'):]
x=x.replace('forecasts/survival-lstm/forecasts.csv','forecast/forecasts.csv')
for token in ["root/(role+","root/case/'runs'","root/'verified","root/'commands","root/'progress"]:x=x.replace(token,token.replace('root','out'))
x=x.replace('timeout 90s','timeout 150s').replace('timeout 60s','timeout 120s')
(r/'run.py').write_text(x)
(r/'frozen.sha256').write_text(''.join(sha(r/f)+'  '+f+'\n' for f in ['cal.json','main.json','build.tgz','run.py','calibrate.py']))

