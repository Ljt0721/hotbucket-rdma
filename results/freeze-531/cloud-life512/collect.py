from util511 import *
import concurrent.futures as cf,subprocess,tarfile,shlex,time
phase=sys.argv[1];assert phase in ['cal','main']
d=R/phase;cfg=js(R/(phase+'.json'));order=cfg['order'];cases={x['label']:x['case'] for x in order}
assert len((d/'progress.log').read_text().splitlines())==len(order)==len(cases)
assert all('removed' in (d/(r+'-cleanup.log')).read_text() for r in 'abc')
a=d/'archives';a.mkdir(exist_ok=True)
tmp=a/'ranges';tmp.mkdir(exist_ok=True)
roles=['coord','a','b','c']
def ssh(role,cmd):
 return ['ssh','-T','-F',str(R.parent/'cloud-20261205-042456/ssh.conf'),'-o','StrictHostKeyChecking=yes','-o','BatchMode=yes','-o','ConnectTimeout=15','-o','ServerAliveInterval=12','-o','ServerAliveCountMax=3','fyp-'+role,'cd /root/cloud-life512-'+phase+' && '+cmd]
def prepare(role):
 f=a/(role+'.sha256');i=a/(role+'.json');remote='../life512-'+phase+'-'+role+'.tar.xz'
 cmd=f'umask 077; set -eo pipefail; if test ! -s {remote}; then tar -cf - -T - | xz -3 -c > {remote}.tmp && mv {remote}.tmp {remote}; fi; sha256sum {remote}; wc -c < {remote}'
 for loop in range(6):
  try:
   if not f.exists():
    b=subprocess.check_output(ssh(role,'sha256sum */*'),timeout=120)
    assert len(b.splitlines())==len(order)*(6 if role=='coord' else 1)
    f.write_bytes(b)
   names=sorted([v.split()[1] for v in f.read_text().splitlines()],key=lambda k:(k.split('/')[1],cases[k.split('/')[0]],k.split('-')[-1],k))
   if not i.exists():
    info=subprocess.check_output(ssh(role,cmd),input=('\n'.join(names)+'\n').encode(),timeout=240).decode().split()
    save(i,dict(digest=info[0],size=int(info[-1]),remote=remote))
   print(role,js(i)['size'],flush=True)
   return role,js(i)
  except subprocess.SubprocessError:time.sleep(2)
 raise RuntimeError(role)
with cf.ThreadPoolExecutor(4) as pool:info=dict(pool.map(prepare,roles))
step=524288
def chunk(job):
 role,i=job;z=info[role];f=tmp/(role+str(i))
 n=min(step,z['size']-i*step)
 for trial in range(8):
  have=f.stat().st_size if f.exists() else 0
  if have==n:return
  try:
   cmd=f"dd if={z['remote']} iflag=skip_bytes,count_bytes skip={i*step+have} count={n-have} bs=65536 status=none"
   with f.open('ab') as out:subprocess.run(ssh(role,cmd),stdout=out,timeout=140,check=True)
  except subprocess.SubprocessError:continue
 assert f.stat().st_size==n
def parts(role):return [(role,i) for i in range((info[role]['size']+step-1)//step)]
jobs=[z for k in roles if not (a/(k+'.tar.xz')).exists() for z in parts(k)]
with cf.ThreadPoolExecutor(8) as pool:
 for i,_ in enumerate(pool.map(chunk,jobs)):
  if i%5==0:print(i+1,len(jobs),flush=True)
rows=[]
for k in roles:
 dest=a/(k+'.tar.xz')
 if not dest.exists():
  b=b''.join((tmp/(k+str(i))).read_bytes() for _,i in parts(k))
  assert hashlib.sha256(b).hexdigest()==info[k]['digest']
  dest.write_bytes(b)
 assert sha(dest)==info[k]['digest']
 ref={name:h for h,name in (v.split() for v in (a/(k+'.sha256')).read_text().splitlines())}
 with tarfile.open(dest) as tar:
  for m in tar:
   assert m.isfile() and m.name in ref
   l,n=m.name.split('/');b=tar.extractfile(m).read();h=ref.pop(m.name)
   assert hashlib.sha256(b).hexdigest()==h
   p=d/cases[l]/'runs'/l/n;p.parent.mkdir(parents=True,exist_ok=True)
   if p.exists():assert sha(p)==h
   else:p.write_bytes(b)
   rows.append(dict(role=k,archive=dest.name,label=l,file=n,bytes=len(b),sha256=h))
 assert not ref
assert len(rows)==len(order)*9==len(set((v['label'],v['file']) for v in rows))
write(d/'raw-files.csv',rows);print('verified',len(rows))
