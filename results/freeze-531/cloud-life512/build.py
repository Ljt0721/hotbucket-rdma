from util511 import *
import shutil,tarfile,difflib
assert not (R/'main').exists()
root=R/'source';shutil.copytree(P/'source',root,dirs_exist_ok=True)
f=root/'rdma/rdma_kv_main.cpp';orig=f.read_text()
s='#include <cmath>\n'+orig
s=s.replace('const bool peak_mode=direct || joint || q.admission=="peak";','const bool peak_mode=q.policy=="shared-forecast"; std::vector<std::vector<double>> history;')
s=s.replace('cluster.AdvanceWindow(op.window);','cluster.AdvanceWindow(op.window); if(peak_mode && observed_window){history.push_back(logical_bucket_gets);if(history.size()>6)history.erase(history.begin());}')
s=s[:s.index('                        auto decision = ChooseSharedCopy')]+(R/'decision.inc').read_text().replace('MODEL',(R/'models.inc').read_text())+'\n'+s[s.index('                        if (decision.apply) {'):]
s=s.replace('net_prediction_ms','life')
f.write_bytes(s.encode())
(R/'main.diff').write_text(''.join(difflib.unified_diff(orig.splitlines(True),s.splitlines(True))))
with tarfile.open(R/'main.tgz','w:gz') as t:
 t.add(root,arcname='.')
 for c in js(R/'main.json')['cases']:
  for k in ['inputs/workload.csv','inputs/plan.json','forecast/forecasts.csv']:t.add(R/c/k,arcname=c+'/'+k)
p=R/'run.py';s=p.read_text().replace('    return cmd\n','    setarg("copy-cost-ms",7.547636709876544)\n    setarg("copy-threshold",10)\n    return cmd+["--pad-kib","1024"]\n')
assert 'pad-kib' in s;p.write_text(s)
p=R/'collect.py';p.write_text(p.read_text().replace('factor511','life512'))
freeze(R/'main.sha256',[x.relative_to(R).as_posix() for x in sorted(R.rglob('*')) if x.is_file() and 'source' not in x.parts and '__pycache__' not in x.parts and x.name!='main.sha256'])
