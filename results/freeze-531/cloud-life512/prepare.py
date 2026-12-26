from util511 import *
import io,shutil,zstandard as zstd,numpy as np,random,torch
from sklearn.linear_model import Ridge
from sklearn.tree import DecisionTreeRegressor
assert not (R/'main').exists()
seed=512123
torch.set_num_threads(1);torch.manual_seed(seed)
d=R/'raw';d.mkdir(exist_ok=True)
def stream(c,n):
 src=R.parent/'cloud-cold57/raw'
 for ext in ['.zst','.json']:shutil.copyfile(src/(c+ext),d/(c+ext))
 p=d/(c+'.zst');assert sha(p)==js(p.with_suffix('.json'))['sha256']
 old=read(src/(c+'-clean.csv'))
 rows=[];bad=[];duplicates=0;seen=set();back=0;prev=0
 with p.open('rb') as f,zstd.ZstdDecompressor().stream_reader(f) as u:
  for i,z in enumerate(csv.DictReader(io.TextIOWrapper(u)),2):
   try:
    assert len(z)==15 and None not in z and None not in z.values()
    stamp=int(z['timestamp']);k=z['cacheKey'].strip()
    if stamp<0 or not k or k=='-':raise ValueError('missing key/time')
    if int(z['objectSize'])<0 or int(z['responseSize'])<0:raise ValueError('negative size')
   except (ValueError,AssertionError) as e:bad.append(dict(line=i,reason=str(e) or 'schema'));continue
   if len(rows)<16384:
    o=old[len(rows)];assert int(o['line'])==i and o['key']==k
   else:
    a=tuple(z.values());duplicates+=a in seen;seen.add(a);back+=stamp<prev;prev=stamp
   rows.append(dict(line=i,key=k,stamp=stamp,id=int(hashlib.sha256(k.encode()).hexdigest()[:16],16)))
   if len(rows)==16384+n:break
 rows=rows[16384:];assert len(rows)==n and len({a['id'] for a in rows})==len({a['key'] for a in rows})
 write(d/(c+'-used.csv'),rows);write(d/(c+'-excluded.csv'),bad)
 save(d/(c+'-qa.json'),dict(scanned=i-1,used=n,skipped=16384,excluded=len(bad),duplicate_rows=duplicates,backwards=back,first=rows[0]['stamp'],last=prev))
 return rows
def create(c):
 train=c=='reag';z=stream(c,131072 if train else 8192)
 v=np.array([x['id']%80 for x in z]).reshape(-1,128)
 h=np.stack([np.bincount(u,minlength=80) for u in v])
 a=[]
 for t in range(6,len(h)-2,1 if train else 3):
  b=int(h[t-1].argmax())
  if h[t-1,b]<10:continue
  y=0
  while y<3 and h[t+y,b]>=10:y+=1
  src=b%3;loads=np.bincount(v[t-1]%3,minlength=3)
  dest=min([j for j in range(3) if j!=src],key=lambda j:loads[j]);rel=0
  for batch in v[t-1].reshape(4,32):
   u=np.bincount(batch%3,minlength=3);n=sum(batch==b)//2;rel+=max(u);u[src]-=n;u[dest]+=n;rel-=max(u)
  a.append(dict(case=c,window=t,bucket=b,target=dest,relief=int(rel),**{'x'+str(j):int(x) for j,x in enumerate(h[t-6:t,b])},life=y))
 write(R/(c+'.csv'),a)
 if train:return a
 p=R/c
 for k in ['inputs','forecast']:(p/k).mkdir(parents=True,exist_ok=True)
 ops=[]
 def op(t,o,k,data=''):ops.append(dict(index=len(ops),window=t,operation=o,key=k,value_hex=data))
 keys={x['id']:x['key'] for x in z}
 for k in sorted(keys):op(0,'CREATE',k,hashlib.sha256(keys[k].encode()).hexdigest()*4)
 for j,x in enumerate(z):
  if j%128==0:op(j//128,'WINDOW',0)
  op(j//128,'GET',x['id'])
 f=p/'inputs/workload.csv';write(f,ops);save(p/'inputs/plan.json',dict(nodes=3,buckets=80,horizon=3,windows=64,workload_sha256=sha(f)))
 write(p/'forecast/forecasts.csv',[dict(window=u['window'],bucket=u['bucket'],predicted_gets=u['x5'],confidence=1,prediction_ms=0) for u in a])
 return a
def xy(a):return np.array([[float(q['x'+str(i)])/128 for i in range(6)] for q in a]),np.array([q['life'] for q in a])
def vec(z):return '{'+','.join(map(str,np.array(z).ravel().tolist()))+'}'
def node(t,j=0):
 if t.children_left[j]<0:return str(t.value[j,0,0])
 return '(x[%d]<=%.17g?%s:%s)'%(t.feature[j],t.threshold[j],node(t,t.children_left[j]),node(t,t.children_right[j]))
a=create('reag');x,y=xy(a)
ridge=Ridge(alpha=.01).fit(x,y);tree=DecisionTreeRegressor(max_depth=4,min_samples_leaf=5,random_state=seed).fit(x,y)
m=torch.nn.LSTM(1,8,batch_first=True).double();head=torch.nn.Linear(8,1).double()
opt=torch.optim.Adam([*m.parameters(),*head.parameters()],lr=.02)
def predict(x):return head(m(torch.tensor(x[:,:,None]))[0][:,-1])[:,0]
losses=[]
for epoch in range(100):
 opt.zero_grad();loss=((predict(x)-torch.tensor(y))**2).mean();loss.backward();opt.step();losses.append(dict(epoch=epoch+1,mse=loss.item()))
write(R/'loss.csv',losses);torch.save((m.state_dict(),head.state_dict()),R/'lstm.pt')
w=[r.detach().numpy() for r in m.parameters()]+[r.detach().numpy() for r in head.parameters()]
code='double life=3;\nif(q.admission=="ridge"){const double a[]='+vec(ridge.coef_)+';life='+str(ridge.intercept_)+';for(int j=0;j<6;j++)life+=a[j]*x[j];}\nelse if(q.admission=="tree")life='+node(tree.tree_)+';\nelse if(q.admission=="lstm"){\n'
for k,r in zip(['wi','wh','bi','bh','wo','bo'],w):code+='static const double '+k+'[]='+vec(r)+';\n'
code+=(R/'lstm.inc').read_text()
(R/'models.inc').write_text(code)
print('trained',len(a),np.bincount(y))
arms=['none','always','persist','ridge','tree','lstm'];cases=['rnha','rprn'];g=random.Random(seed);orders={};order=[]
for c in cases:
 a=create(c);x,y=xy(a)
 for u,r,t,l in zip(a,ridge.predict(x),tree.predict(x),predict(x).detach().numpy()):
  u.update(persist=3.,ridge=float(np.clip(r,0,3)),tree=float(t),lstm=float(np.clip(l,0,3)))
 write(R/(c+'.csv'),a);print(c,len(a))
 ar=g.sample(arms,6);v=[[ar[(j+k)%6] for k in [0,1,5,2,4,3]] for j in range(6)];g.shuffle(v);orders[c]=v
for b in range(-1,6):
 for c in g.sample(cases,2):
  for arm in (g.sample(arms,6) if b<0 else orders[c][b]):order.append(dict(case=c,arm=arm,block=b,label=f'b{b+1}-{c}-{arm}'))
save(R/'main.json',dict(order=order,cases=cases,arms=arms))
