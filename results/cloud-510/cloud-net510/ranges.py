from pathlib import Path
import subprocess,hashlib,concurrent.futures as cf,time
r=Path(__file__).resolve().parent
a=r/'main/archives';arc=a/'coord.tar.xz';part=a/'coord.tar.xz.partial'
tmp=a/'ranges';tmp.mkdir(exist_ok=True)
remote='/root/cloud-net510-coord.tar.xz'
def ssh(cmd):
 return ['ssh','-T','-F',str(r.parent/'cloud-20261205-042456/ssh.conf'),'-o','StrictHostKeyChecking=yes','-o','BatchMode=yes','-o','ConnectTimeout=12','-o','ServerAliveInterval=12','-o','ServerAliveCountMax=3','fyp-coord',cmd]
for attempt in range(5):
 try:
  hh=subprocess.check_output(ssh(f'sha256sum {remote}; wc -c < {remote}'),timeout=40).decode().split()
  digest=hh[0];size=int(hh[-1]);assert size==32100684;break
 except subprocess.SubprocessError:time.sleep(1)
step=1024*1024
def one(i):
 f=tmp/str(i)
 end=min(size,(i+1)*step);n=end-i*step
 for u in range(8):
  if arc.exists():return
  if f.exists() and f.stat().st_size==n:return
  if part.exists():
   with part.open('rb') as g:
    if g.seek(0,2)>=end:
     g.seek(i*step);f.write_bytes(g.read(n));return
  already=f.stat().st_size if f.exists() else 0
  try:
   cmd=f'dd if={remote} iflag=skip_bytes,count_bytes skip={i*step+already} count={n-already} bs=65536 status=none'
   with f.open('ab') as g:subprocess.run(ssh(cmd),stdout=g,timeout=180,check=True)
  except subprocess.SubprocessError:continue
  if f.stat().st_size==n:print(i,flush=True);return
 assert arc.exists() or f.stat().st_size==n
indices=list(range((size+step-1)//step))
with cf.ThreadPoolExecutor(8) as pool:list(pool.map(one,indices[::-1]))
if not arc.exists():
 b=b''.join((tmp/str(i)).read_bytes() for i in indices)
 assert len(b)==size and hashlib.sha256(b).hexdigest()==digest
 (tmp/'verified.xz').write_bytes(b)
 print('verified',digest)
