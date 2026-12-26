import sys,subprocess,concurrent.futures as cf,hashlib,csv,json
from pathlib import Path
def remote(role):
 cmd=['ssh','-T','-F','cloud-20261205-042456/ssh.conf','-o','BatchMode=yes','-o','StrictHostKeyChecking=yes','-o','ConnectTimeout=15','fyp-'+role]
 return subprocess.check_output(cmd+['cd /root/'+r.name+'-'+phase+' && sha256sum */*'],timeout=180)
for item in sys.argv[1:]:
 name,phase=item.split('/')
 assert name in ['payload','node'] and phase in ['cal','main']
 r=Path('cloud-'+name+'56');d=r/phase
 with cf.ThreadPoolExecutor(4) as pool:data=b''.join(pool.map(remote,['coord','a','b','c']))
 assert len(data.splitlines())==len(json.loads((r/(phase+'.json')).read_text())['order'])*(9 if name=='payload' else 10)
 (d/'remote.sha256').write_bytes(data)
 print(item,len(data.splitlines()),flush=True)
 if (d/'raw-files.csv').exists():
  ref={f"{a['label']}/{a['file']}":a['sha256'] for a in csv.DictReader((d/'raw-files.csv').open())}
  assert {p:h for h,p in (line.split() for line in data.decode().splitlines())}==ref
  print('matched')

