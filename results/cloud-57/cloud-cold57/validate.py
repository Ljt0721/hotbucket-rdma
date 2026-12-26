from method import *
import io,zstandard as zstd,shutil,time
import numpy as np,torch
sys.path.insert(0,str(R.parent/'rdma-hotbucket-lstm'))
from ml.replica_survival import features,make_network
torch.set_num_threads(1)
for line in (R/'before-data.sha256').read_text().splitlines():
 h,f=line.split();assert sha(R/f)==h
net=make_network('lstm',6,32).eval()
checkpoint=torch.load(R/'lstm.pt',map_location='cpu',weights_only=True);print(checkpoint['kind'],checkpoint['context'],checkpoint['horizon'],checkpoint['features']);net.load_state_dict(checkpoint['state'])
@torch.inference_mode()
def forecast(h,b):
 x,s=features(h[:,[b],:].transpose(1,2,0).copy())
 return float(net(torch.from_numpy(x)).numpy()[0]*s[0])
for _ in range(10):forecast(np.ones((6,80,2)),0)
def clean(c):
 p=R/'raw'/(c+'.zst');assert sha(p)==js(p.with_suffix('.json'))['sha256']
 good=[];bad=[];prev=0;dups=set();duplicates=0;unordered=0
 with p.open('rb') as f,zstd.ZstdDecompressor().stream_reader(f) as s:
  inp=csv.DictReader(io.TextIOWrapper(s))
  for i,z in enumerate(inp,2):
   try:
    assert len(z)==15 and None not in z and None not in z.values()
    stamp=int(z['timestamp']);k=z['cacheKey'].strip()
    if stamp<0 or not k or k=='-':raise ValueError('missing identity or time')
    if int(z['objectSize'])<0 or int(z['responseSize'])<0:raise ValueError('negative size')
   except (ValueError,AssertionError) as e:
    bad.append(dict(line=i,reason=str(e) or 'schema'));continue
   unordered+=int(stamp<prev);prev=stamp
   a=tuple(z.values());duplicates+=int(a in dups);dups.add(a)
   good.append(dict(line=i,stamp=stamp,key=k,size=int(z['objectSize']),response=int(z['responseSize']),hit=z['cache_hit']))
   if len(good)==16384:break
 assert len(good)==16384
 write(R/'raw'/(c+'-excluded.csv'),bad,['line','reason'])
 write(R/'raw'/(c+'-clean.csv'),good)
 return good,dict(cluster=c,scanned=i-1,retained=len(good),excluded=len(bad),duplicates=duplicates,backwards=unordered,unique=len(set(v['key'] for v in good)),first=good[0]['stamp'],last=prev)
def project(good,n,p):
 inputs=p/'inputs';pred=p/'forecast'
 for folder in [inputs,pred]:folder.mkdir(parents=True,exist_ok=True)
 seq=[];keys={};ops=[]
 for z in good:
  k=z['key'];x=int.from_bytes(hashlib.sha256(k.encode()).digest()[:8],'big')
  v=(x//80)*80+x%n
  assert keys.setdefault(v,k)==k and not 1000000000<=v<1000000080
  seq.append(v)
 def add(t,op,v,data=''):ops.append(dict(index=len(ops),window=t,operation=op,key=v,value_hex=data))
 for v in sorted(keys):add(0,'CREATE',v,hashlib.sha256(keys[v].encode()).hexdigest()*4)
 counts=np.zeros((16,80,2))
 for i,v in enumerate(seq):
  t=i//256
  if i%256==0:add(t,'WINDOW',0)
  add(t,'GET',v);counts[t,v%80,0]+=1
 write(inputs/'workload.csv',ops);np.save(inputs/'counts.npy',counts)
 forecasts=[]
 for t in range(6,14):
  h=counts[t-6:t];b=int(h[-1,:,0].argmax())
  if h[-1,b,0]<20:continue
  start=time.perf_counter_ns();v=forecast(h,b);ms=(time.perf_counter_ns()-start)/1e6
  forecasts.append(dict(window=t,bucket=b,predicted_gets=v,confidence=1,prediction_ms=ms))
 write(pred/'forecasts.csv',forecasts,'window bucket predicted_gets confidence prediction_ms'.split())
 save(inputs/'plan.json',dict(nodes=3,buckets=80,active=n,windows=16,horizon=3,ttl=3,threshold=20,forecast_min_gets=0,read_batch_size=32,workload_sha256=sha(inputs/'workload.csv')))
quality=[];summary=[];paths=[]
for c in ['reag','rnha','rprn']:
 good,q=clean(c);quality.append(q);print(q)
 for j in range(4):
  for n in [80,15]:
   case=c+str(n);p=R/case if j==0 else R/'offline'/str(j)/case
   project(good[4096*j:4096*(j+1)],n,p);paths.append((case,j,p))
for c in ['persistent','transient']:
 for sub in ['inputs','forecast']:shutil.copytree(P/c/sub,R/c/sub)
 paths.append((c,0,R/c))
write(R/'quality.csv',quality)
rates=js(R/'rates56.json');pri=js(R/'prior.json');prefix=0
for c,j,p in paths:
 wins,pred=loadcase(p);plan=js(p/'inputs/plan.json')
 price=rates[(c if c in ['persistent','transient'] else 'twitter-b')+'1024']
 plan.update({k+'_cost_ms':v for k,v in price.items()})
 for arm in arms:
  z=run(wins,pred,arm,plan,pri)
  for t in pred:
   y=run(wins[:t]+[[]],{k:f for k,f in pred.items() if k<=t},arm,plan,pri)
   assert y['actions']==[v for v in z['actions'] if v[0]<=t];prefix+=1
  if arm=='none':base=z['peak']
  summary.append(dict(case=c,segment=j,arm=arm,candidates=len(pred),copies=len(z['actions']),unused=list(z['used'].values()).count(0),replica_reads=sum(z['used'].values()),model_ms=(base-z['peak'])*price['read']-price['copy']*len(z['actions'])-z['charge'],actions=json.dumps(z['actions'])))
write(R/'offline.csv',summary)
print('prefix checks',prefix)
for z in summary:
 if z['segment']==0 and z['arm'] in ['gate','prior']:print(z['case'],z['arm'],z['candidates'],z['copies'],z['replica_reads'],round(z['model_ms'],2))


