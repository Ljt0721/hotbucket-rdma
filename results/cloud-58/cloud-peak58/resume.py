# Preserve initial session. Run only unstarted labels and reuse matching private guards.
from pathlib import Path
import shutil,json
d=Path(__file__).resolve().parent
m=d/'main';prior=d/'interruption';prior.mkdir(exist_ok=True)
for p in m.glob('*.log'):
 if not (prior/p.name).exists():shutil.copyfile(p,prior/p.name)
rows=json.loads((d/'main.json').read_text())['order']
labels=[v.split()[0] for v in (m/'progress.log').read_text().splitlines()]
assert len(labels)==255 and labels==[a['label'] for a in rows[:255]]
assert set(v.stem for v in (m/'commands').glob('*.json'))==set(labels)
s=(d/'run.py').read_text().replace('out.mkdir()','out.mkdir(exist_ok=True)').replace('order=contract[\'order\']',"order=contract['order'][255:]")
s=s.replace("role+'-ssh.log'","role+'-resume-ssh.log'").replace("role+'-ready.log'","role+'-resume-ready.log'")
s=s.replace("s.call(f'umask 077 && mkdir {dst}');created.append(role)", """s.call(f'umask 077 && test -d {dst}')
        match=s.call(f'cd {dst} && ls -1d b*')
        assert sorted(match.splitlines())==sorted(labels)
        if role!='coord':
            port=17800+roles.index(role)-1
            s.call(f"for t in {{1..100}}; do ss -ltn | grep -q :{port} || break; sleep 1; done; ! ss -ltn | grep -q :{port}")
            last=s.call(f'tail -1 {dst}/{labels[-1]}/server-node-{roles.index(role)-1}.log')
            (prior/(role+'-last.txt')).write_text(last)
""")
s=s.replace("nodes[role].call('iptables -w -I '+rule)", "nodes[role].call('iptables -w -C '+rule+' 2>/dev/null || iptables -w -I '+rule)")
s=s.replace("stop(role);nodes[role].call('iptables -w -D '+rule)","stop(role);nodes[role].call('iptables -w -D '+rule+' && ! iptables -w -C '+rule+' 2>/dev/null')")
s=s.replace("    for s in nodes.values():s.close()", "    for s in nodes.values():s.close()")
s=s.replace('ConnectTimeout=10',"ConnectTimeout=15','-o','ConnectionAttempts=5")
exec(compile(s,'resume_driver','exec'))
