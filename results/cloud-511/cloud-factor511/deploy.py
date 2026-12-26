from pathlib import Path
import subprocess,hashlib
r=Path(__file__).resolve().parent
import sys
phase=sys.argv[1];dest='/root/'+r.name+'-'+phase+'-build'
cmd=['ssh','-T','-F',str(r.parent/'cloud-20261205-042456/ssh.conf'),'-o','BatchMode=yes','-o','ConnectTimeout=15','-o','ConnectionAttempts=5','fyp-coord']
arc=r/(phase+'.tgz')
h=hashlib.sha256(arc.read_bytes()).hexdigest()
with arc.open('rb') as f,(r/(phase+'.log')).open('xb') as log:
 subprocess.run(cmd+[f'umask 077 && mkdir {dest} && cd {dest} && cat > build.tgz && echo "{h}  build.tgz" | sha256sum -c - && tar -xzf build.tgz && cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DHOTBUCKET_ENABLE_RDMA=ON && cmake --build build -j3 --target hotbucket_rdma_kv hotbucket_remote_kv_tests && cd build && ctest -R hotbucket_remote_kv_tests --output-on-failure && sha256sum hotbucket_rdma_kv'],stdin=f,stdout=log,stderr=subprocess.STDOUT,check=True,timeout=900)
with (r/(phase+'.bin')).open('xb') as binary:subprocess.run(cmd+['cat '+dest+'/build/hotbucket_rdma_kv'],stdout=binary,check=True)
assert hashlib.sha256((r/(phase+'.bin')).read_bytes()).hexdigest() in (r/(phase+'.log')).read_text()

