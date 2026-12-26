import concurrent.futures as cf
import hashlib
import json
import random
import shlex
import shutil
import subprocess
import tarfile
from pathlib import Path

root = Path(__file__).resolve().parent
base = root.parent
previous = base / 'cloud-forecast-dev-20261205-081759'
cfg = base / 'cloud-20261205-042456/ssh.conf'
import sys
phase=sys.argv[1];assert phase in ['cal','main']
dst='/root/'+root.name+'-'+phase
build='/root/'+root.name+'-build'
binary=build+'/build/hotbucket_rdma_kv'
contract=json.loads((root/(phase+'.json')).read_text())
out=root/phase;out.mkdir()
order=contract['order']
old=base/'cloud-four-policy-20261207-122245'
for line in (root/'frozen.sha256').read_text().splitlines():
    h,f=line.split()
    assert hashlib.sha256((root/f).read_bytes()).hexdigest()==h
server='/root/'+old.name+'-build/build/hotbucket_rdma_kv'
def prepare_command(row):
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
class Shell:
    def __init__(self, role):
        self.role=role
        self.proc=subprocess.Popen(['ssh','-T','-F',str(cfg),'-o','BatchMode=yes','-o','ConnectTimeout=10','-o','ServerAliveInterval=15','-o','ServerAliveCountMax=2','fyp-'+role,'bash -s'],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=(out/(role+'-ssh.log')).open('wb'))
    def call(self, cmd):
        marker='__FYP_STATUS__'
        self.proc.stdin.write((cmd+'\nprintf "'+marker+'%d\\n" "$?"\n').encode())
        self.proc.stdin.flush()
        lines=[]
        for line in self.proc.stdout:
            val=line.decode(errors='replace').rstrip()
            if val.startswith(marker):
                if int(val[len(marker):]): raise RuntimeError(f'{self.role}: {cmd}: {lines}')
                return '\n'.join(lines)
            lines.append(val)
        raise RuntimeError(f'{self.role} SSH ended: {lines}')
    def close(self):
        self.proc.stdin.close()
        self.proc.wait(timeout=20)
roles=['coord','a','b','c']
ips=['192.0.2.1','192.0.2.2','192.0.2.3']
nodes={}; guards={}; created=[]
def stop(node):
    # pid is an owned child of the persistent management shell.
    return nodes[node].call('if test -n "${srv:-}"; then kill "$srv" 2>/dev/null || true; wait "$srv" 2>/dev/null || true; unset srv; fi')
def start(i,label):
    node=roles[i+1]; port=17800+i
    args=[server,'server','--port',str(port),'--node-id',str(i),'--nodes','3','--buckets','80','--bind-ip',ips[i]]
    log=f'{dst}/{label}/server-node-{i}.log'
    return nodes[node].call(f'mkdir {dst}/{label} && {{ timeout 150s {shlex.join(args)} > {log} 2>&1 & srv=$!; }} && for t in {{1..150}}; do grep -q kv_server_ready {log} && break; kill -0 "$srv" || break; sleep .1; done; grep -q kv_server_ready {log}')
def collect(role):
    arc=out/(role+'.tgz')
    with arc.open('xb') as stream:
        subprocess.run(['ssh','-T','-F',str(cfg),'fyp-'+role,f'tar -C {dst} -czf - .'],stdout=stream,check=True,timeout=900)
    with tarfile.open(arc) as t:
        for m in t:
            if not m.isfile(): continue
            rel=Path(m.name)
            if rel.is_absolute() or '..' in rel.parts: raise ValueError(m.name)
            case=next(c['case'] for c in order if c['label']==rel.parts[0])
            target=out/case/'runs'/rel
            target.parent.mkdir(exist_ok=True,parents=True)
            with target.open('xb') as f: shutil.copyfileobj(t.extractfile(m),f)
try:
    for role in roles:nodes[role]=Shell(role)
    for role in roles:
        s=nodes[role]
        info=s.call('hostname && rdma link && sha256sum '+(binary if role=='coord' else server))
        if hashlib.sha256(((root/'coordinator.bin') if role=='coord' else (old/'kv.bin')).read_bytes()).hexdigest() not in info or 'state ACTIVE' not in info: raise ValueError(info)
        (out/(role+'-ready.log')).write_text(info)
        s.call(f'umask 077 && mkdir {dst}');created.append(role)
    coord=nodes['coord']
    for i,role in enumerate(roles[1:]):
        rule=f'INPUT -p tcp --dport {17800+i} ! -s 192.0.2.4/32 -m comment --comment {root.name} -j DROP'
        nodes[role].call('iptables -w -I '+rule); guards[role]=rule
    wanted = {}
    for case in contract['cases']:
        for rel in ['inputs/workload.csv','inputs/plan.json','forecast/forecasts.csv']:
            wanted[f'{build}/{case}/{rel}']=hashlib.sha256((root/case/rel).read_bytes()).hexdigest()
    actual=coord.call('sha256sum '+' '.join(map(shlex.quote,wanted)))
    assert {line.split()[1]:line.split()[0] for line in actual.splitlines()}==wanted
    (out/'verified-inputs.json').write_text(json.dumps(wanted,indent=2))
    with cf.ThreadPoolExecutor(3) as pool:
        for row in order:
            label=row['label']
            futures=[pool.submit(start,i,label) for i in range(3)]
            try:
                for f in futures:f.result()
                cmd=prepare_command(row)
                (out/'commands').mkdir(exist_ok=True)
                (out/'commands'/(label+'.json')).write_text(json.dumps(cmd,indent=2))
                coord.call(f'mkdir {dst}/{label} && timeout 120s {shlex.join(cmd)} > {dst}/{label}/stdout.log 2> {dst}/{label}/stderr.log')
                msg=coord.call(f'grep -E "^(batch_elapsed_ms|failures)=" {dst}/{label}/stdout.log')
                if 'failures=0' not in msg: raise ValueError(msg)
                with (out/'progress.log').open('a') as progress:print(label,msg.replace('\n',' '),file=progress)
                print(label,msg.replace('\n',' '),flush=True)
            finally:
                for f in futures:
                    try:f.result()
                    except Exception:pass
                list(pool.map(stop,roles[1:]))
finally:
    for role,rule in guards.items():
        stop(role);nodes[role].call('iptables -w -D '+rule)
        (out/(role+'-cleanup.log')).write_text('service stopped and temporary rule removed')
    for s in nodes.values():s.close()
    with cf.ThreadPoolExecutor(4) as transfers:
        list(transfers.map(collect,created))
