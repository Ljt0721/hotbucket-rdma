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
  names=sorted(ref,key=lambda v:(v.split('/')[1],cases[v.split('/')[0]],v.split('-')[-1],v))
  src=' '.join(shlex.quote(v) for v in names)
  cmd=f'umask 077; set -eo pipefail; if test ! -s {remote}; then tar -cf - -T - | xz -4 -c > {remote}.tmp && mv {remote}.tmp {remote}; fi; sha256sum {remote}; wc -c < {remote}'
  for i in range(8):
   try:
    info=subprocess.check_output(ssh(role,cmd),input=('\n'.join(names)+'\n').encode(),timeout=300).decode().split()
    digest=info[0];size=int(info[-1]);print(role,size,flush=True)
    if not dest.exists():
     used=part.stat().st_size if part.exists() else 0
     if used<size:
      with part.open('ab') as out:subprocess.run(ssh(role,f'tail -c +{used+1} {remote}'),stdout=out,timeout=1200,check=True)
     assert sha(part)==digest
     part.rename(dest)
    assert sha(dest)==digest
    break
   except subprocess.SubprocessError as ex:print(role,i,type(ex).__name__,flush=True);time.sleep(2)
  unpack(dest)
 assert not ref
 print(role,len(rows),'verified',flush=True)
 return rows
with cf.ThreadPoolExecutor(4) as pool:result=[v for chunk in pool.map(download,['coord','a','b','c']) for v in chunk]
assert len(result)==2268==len(set((z['label'],z['file']) for z in result))
write(d/'raw-files.tmp',result);(d/'raw-files.tmp').rename(d/'raw-files.csv')
print('2268 matching records')
