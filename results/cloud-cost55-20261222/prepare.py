import hashlib,json,random,tarfile,shutil,difflib
from pathlib import Path
r=Path(__file__).resolve().parent
old=r.parent/'cloud-four-policy-20261207-122245'
cases=['persistent','transient']
delays=[0,9,12,18,30]
rand=random.Random(551222)
first={}
for c in cases:
 for d in delays:
  a=['on','off']*3;rand.shuffle(a);first[c,d]=a
order=[]
for b in range(-1,6):
 units=[(c,d) for c in cases for d in delays+[-1]]
 rand.shuffle(units)
 for c,d in units:
  lead=first.get((c,d),['on']*6)[b]
  for arm in (['none'] if d==-1 else [lead,'off' if lead=='on' else 'on']):
   order.append(dict(block=b,case=c,delay=max(d,0),arm=arm,label=f'b{b+1}-{c}-d{max(d,0)}-{arm}'))
assert len(set(i['label'] for i in order))==154
protocol=dict(cases=cases,delays=delays,seed=551222,order=order,design='One complete warmup block (-1), six measured blocks, adjacent pairs counterbalanced 3 each way within cell. One no-action per case/block. Restart all three servers before each run. Frozen original survival LSTM and requests. Fixed batch 32, 3-window horizon, shared eligibility, candidate ordering, routing and cost inputs. Delay in milliseconds added synchronously to each copy in both arms, C=0.731668 + delay. OFF takes best eligible move regardless of net, ON requires net > 0. Charge replay plus frozen prediction time once. Positive paired OFF minus ON favours gate. All 10 means and descriptive 95% paired t intervals (df=5), copy counts, unused copies, and elapsed install cost. No selection on timing. Abort on errors and retain incomplete runs. Levels chosen using earlier benefit logs; same two traces reused. Stress test, not new natural costs or an independent workload sample.')
(r/'protocol.json').write_text(json.dumps(protocol,indent=2))
with tarfile.open(old/'source.tgz') as t:
 for m in t:
  if not m.isfile() or '__pycache__' in m.name:continue
  assert not Path(m.name).is_absolute() and '..' not in Path(m.name).parts
  p=r/'source'/m.name;p.parent.mkdir(parents=True,exist_ok=True)
  p.write_bytes(t.extractfile(m).read())
patch=''
for f in ['rdma/rdma_kv_main.cpp','include/hotbucket/shared_forecast_rule.hpp']:
 p=r/'source'/f
 a=p.read_text(encoding='utf8')
 if f.endswith('cpp'):
  b='#include <thread>\n'+a.replace('struct Options {','struct Options {\n    std::size_t stress_ms=0;').replace('else if (name == "--copy-cost-ms")','else if (name == "--stress-ms") q.stress_ms = Number(value);\n        else if (name == "--gate-enabled") q.rule.gate_enabled = Number(value) != 0;\n        else if (name == "--copy-cost-ms")').replace('const auto bytes = cluster.Replicate(static_cast<std::uint32_t>(decision.bucket)', 'if(q.stress_ms) std::this_thread::sleep_for(std::chrono::milliseconds(q.stress_ms));\n                            const auto bytes = cluster.Replicate(static_cast<std::uint32_t>(decision.bucket)')
  assert b.count('sleep_for')==a.count('sleep_for')+1
 else:
  b=a.replace('struct SharedRuleConfig {','struct SharedRuleConfig {').replace('double forecast_min_gets{-1};','bool gate_enabled{true};\n    double forecast_min_gets{-1};').replace('if ((threshold_only && !best.apply) || net > best.net_ms)','if (((threshold_only || !config.gate_enabled) && !best.apply) || net > best.net_ms)')
  assert '!config.gate_enabled' in b
  b=b.replace('bool gate_enabled{true};\n    double forecast_min_gets{-1};','double forecast_min_gets{-1};\n    bool gate_enabled{true};').replace(' // Negative one preserves the historical demand gate.','')
 p.write_bytes(b.encode())
 patch+=''.join(difflib.unified_diff(a.splitlines(True),b.splitlines(True),f,f))
(r/'experiment.diff').write_text(patch)
for c in cases:
 for s in ['inputs/plan.json','inputs/workload.csv','forecasts/survival-lstm/forecasts.csv','forecasts/survival-lstm/metadata.json']:
  p=r/c/s;p.parent.mkdir(exist_ok=True,parents=True);shutil.copyfile(old/c/s,p)
with tarfile.open(r/'build.tgz','w:gz') as t:
 t.add(r/'source',arcname='.')
 for c in cases:t.add(r/c,arcname=c)
(r/'frozen.sha256').write_text(''.join(hashlib.sha256((r/f).read_bytes()).hexdigest()+'  '+f+'\n' for f in ['protocol.json','experiment.diff','build.tgz']))

