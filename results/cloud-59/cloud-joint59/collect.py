from method import *
import subprocess,tarfile,time,concurrent.futures as cf,os
d=R/'main';order=js(R/'main.json')['order'];cases={z['label']:z['case'] for z in order}
for _ in range(250):
 if len(list(d.glob('*-cleanup.log')))==3:break
 time.sleep(10)
else:raise TimeoutError('Waiting for replay cleanup')
assert len((d/'progress.log').read_text().splitlines())==len(order)
a=d/'archives';a.mkdir(exist_ok=True)
def ssh(role,cmd):
 return ['ssh','-T','-F',str(R.parent/'cloud-20261205-042456/ssh.conf'),'-o','StrictHostKeyChecking=yes','-o','BatchMode=yes','-o','ConnectTimeout=15','fyp-'+role,'cd /root/cloud-joint59-main && '+cmd]
roles=['coord','a','b','c']
def manifest(role):
 f=a/(role+'.sha256')
 if not f.exists():
  for i in range(4):
   try:
    b=subprocess.check_output(ssh(role,'sha256sum */*'),timeout=100)
    assert len(b.splitlines())==len(order)*(6 if role=='coord' else 1)
    f.write_bytes(b);break
   except Exception as e:print(e,flush=True)
 return dict((p,h) for h,p in (s.split() for s in f.read_text().splitlines()))
with cf.ThreadPoolExecutor(4) as pool:hashes=dict(zip(roles,pool.map(manifest,roles)))
def download(task):
 role,j,n=task;dest=a/(role+str(j)+'.tgz');labels=list(cases)[j::n]
 ref={k:v for k,v in hashes[role].items() if k.split('/')[0] in labels}
 for trial in range(6):
  try:
   if not dest.exists():
    part=a/(dest.name+'.part'+str(trial))
    with part.open('wb') as stream:subprocess.run(ssh(role,'tar -czf - '+' '.join(labels)),stdout=stream,timeout=[55,75,100,145,270,480][trial],check=True)
    part.rename(dest)
   break
  except (subprocess.SubprocessError,OSError) as e:print(role,j,trial,type(e).__name__,flush=True)
 rows=[]
 with tarfile.open(dest) as tar:
  for m in tar:
   if m.isdir():continue
   assert m.isfile() and m.name in ref
   label,name=m.name.split('/')
   data=tar.extractfile(m).read();h=ref.pop(m.name)
   assert hashlib.sha256(data).hexdigest()==h
   p=d/cases[label]/'runs'/label/name;p.parent.mkdir(parents=True,exist_ok=True)
   if p.exists():assert p.read_bytes()==data
   else:p.write_bytes(data)
   rows.append(dict(role=role,archive=dest.name,label=label,file=name,bytes=len(data),sha256=h))
 assert not ref;print(dest.name,len(rows),flush=True);return rows
jobs=[(k,i,4) for i in range(4) for k in 'abc']+[('coord',i,24) for i in range(24)]
with cf.ThreadPoolExecutor(6) as pool:result=[v for chunk in pool.map(download,jobs) for v in chunk]
assert len(result)==3024==len(set((z['label'],z['file']) for z in result))
write(d/'raw-files.csv',result);print('3024 matching records')

