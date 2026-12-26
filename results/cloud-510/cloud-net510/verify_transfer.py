from method import *
import concurrent.futures as cf, subprocess,tarfile,os,time,shlex
d=R/'main';a=d/'archives';order=js(R/'main.json')['order'];cases={z['label']:z['case'] for z in order}
def ssh(role,cmd):
 return ['ssh','-T','-F',str(R.parent/'cloud-20261205-042456/ssh.conf'),'-o','StrictHostKeyChecking=yes','-o','BatchMode=yes','-o','ConnectTimeout=14','-o','ServerAliveInterval=15','-o','ServerAliveCountMax=3','fyp-'+role,'cd /root/cloud-net510-main && '+cmd]
def download(role):
 ref={p:h for h,p in (z.split() for z in (a/(role+'.sha256')).read_text().splitlines())}
 assert len(ref)==len(cases)*(6 if role=='coord' else 1)
 rows=[]
 def unpack(dest):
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
 for dest in sorted(a.glob(role+'[0-9]*.tgz')):unpack(dest)
 if ref:
  dest=a/(role+'.tar.xz');part=dest.with_suffix('.xz.partial');remote='../cloud-net510-'+role+'.tar.xz'
  assert dest.is_file()
  unpack(dest)
 assert not ref
 print(role,len(rows),'verified',flush=True)
 return rows
with cf.ThreadPoolExecutor(4) as pool:result=[v for chunk in pool.map(download,['coord','a','b','c']) for v in chunk]
assert len(result)==2268==len(set((z['label'],z['file']) for z in result))
write(d/'raw-files.tmp',result);(d/'raw-files.tmp').rename(d/'raw-files.csv')
print('2268 matching records')
