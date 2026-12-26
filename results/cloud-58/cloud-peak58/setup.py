from pathlib import Path
import shutil,hashlib,random,tarfile,json,difflib
r=Path(__file__).resolve().parent
p=r.parent/'cloud-cold57'
for k in ['source','auditlib']:
 shutil.copytree(p/k,r/k,dirs_exist_ok=True,ignore=shutil.ignore_patterns('__pycache__'))
for k in ['rates56.json','prior.json','run.py','deploy.py','control.json','forecast.json','lstm.pt']:
 shutil.copyfile(p/k,r/k)
cases=[c+str(i) for c in ['reag','rnha','rprn'] for i in range(2)]+['persistent','transient']
for c in cases:
 src=(p if c[-1]=='0' else p/'offline/1')/(c[:-1]+'80') if c[-1].isdigit() else p/c
 for k in ['inputs','forecast']:shutil.copytree(src/k,r/c/k,dirs_exist_ok=True)
arms=['none','gate','two','prior','peak']
seed=580123;g=random.Random(seed);orders={};order=[]
for c in cases:
 a=g.sample(arms,5);v=[a[j:]+a[:j] for j in range(5)]+[g.sample(arms,5)];g.shuffle(v);orders[c]=v
for b in range(-1,6):
 for c in g.sample(cases,len(cases)):
  for a in (g.sample(arms,5) if b<0 else orders[c][b]):
   order.append(dict(case=c,arm=a,block=b,label=f'b{b+1}-{c}-{a}'))
(r/'main.json').write_text(json.dumps(dict(seed=seed,order=order,cases=cases,arms=arms),indent=2))
f=r/'source/rdma/rdma_kv_main.cpp'
orig=f.read_text()
s=orig.replace('const bool adapting=', '''const bool peak_mode=q.admission=="peak";
            struct Observation {std::size_t bucket,node;};
            std::vector<std::vector<Observation>> batches;
            int relief=0;
            const bool adapting=''').replace('Require(adapting ||','Require(peak_mode || adapting ||')
s=s.replace('const auto reads = cluster.GetMany','if(peak_mode) batches.emplace_back();\n                    const auto reads = cluster.GetMany')
s=s.replace('const auto representative = representatives.emplace','''if(peak_mode){
                            const auto bucket=source.key%q.buckets;
                            ++cursor[bucket];
                            batches.back().push_back({bucket,static_cast<std::size_t>(value.node)});
                        }
                        const auto representative = representatives.emplace''')
s=s.replace('admission_weight=1.;sample_count=0;', 'admission_weight=1.;sample_count=0;relief=0;')
s=s.replace('} else admission_weight=static_cast<double>(group);','''} else if(peak_mode){
                                if(decision.apply){
                                    auto parity=cursor[b];
                                    for(const auto& batch:batches){
                                        std::vector<int> base(q.nodes),split(q.nodes);
                                        for(const auto& x:batch){
                                            if(x.bucket==b){
                                                ++base[b%q.nodes];
                                                ++split[(parity++%2) ? decision.target : b%q.nodes];
                                            } else {
                                                ++base[x.node];
                                                ++split[x.node];
                                            }
                                        }
                                        relief+=*std::max_element(base.begin(),base.end())-*std::max_element(split.begin(),split.end());
                                    }
                                    if(relief*q.rule.read_ms*q.rule.horizon<=q.rule.copy_ms)decision.apply=false;
                                }
                            } else admission_weight=static_cast<double>(group);''')
s=s.replace('recent_gets.clear();','if(peak_mode)batches.clear();\n                    recent_gets.clear();').replace(r'weight,samples\n',r'weight,samples,relief\n').replace("<< admission_weight << ',' << sample_count", "<< admission_weight << ',' << sample_count << ',' << relief")
assert s.count('relief+=')==1 and s.count('batches.back()')==1
f.write_bytes(s.encode())
(r/'peak.diff').write_text(''.join(difflib.unified_diff(orig.splitlines(True),s.splitlines(True))))
with tarfile.open(r/'build.tgz','w:gz') as t:
 t.add(r/'source',arcname='.')
 for c in cases:
  for k in ['inputs/workload.csv','inputs/plan.json','forecast/forecasts.csv']:t.add(r/c/k,arcname=c+'/'+k)
s=(p/'method.py').read_text().split('arms=')[0].replace(' history=[',' batches=[]\n history=[')
s=s.replace('   if accept:', '''   relief=0
   if rule=='peak' and best:
    parity=cursor[b]
    for batch in batches:
     base=[0]*3;split=[0]*3
     for k,node in batch:
      if k==b:
       base[b%3]+=1;split[best['target'] if parity%2 else b%3]+=1;parity+=1
      else:base[node]+=1;split[node]+=1
     relief+=max(base)-max(split)
    accept=accept and relief*plan['read_cost_ms']*3>plan['copy_cost_ms']
   if accept:''').replace("log.append(dict(window","log.append(dict(relief=relief,window").replace("  for get,b in win:","  batches=[]\n  for get,b in win:").replace('   cursor[b]+=1;', '   if not sum(load):batches.append([])\n   batches[-1].append((b,node))\n   cursor[b]+=1;')
(r/'method.py').write_text(s+'arms='+repr(arms)+'\n')
s=(p/'collect.py').read_text().replace('cloud-cold57','cloud-peak58')
(r/'collect.py').write_text(s)
s=(p/'audit.py').read_text().replace("['before-data.sha256','frozen.sha256']","['frozen.sha256']").replace("  decisions.append","  assert int(a['relief'])==b['relief']\n  decisions.append").replace('return dict(**x,total_ms','return dict(**x,batch_peak=z["peak"],total_ms')
(r/'audit.py').write_text(s)
files=['protocol.md','setup.py','main.json','rates56.json','prior.json','build.tgz','peak.diff','method.py','audit.py','run.py','forecast.json','control.json','deploy.py','collect.py','lstm.pt']
(r/'frozen.sha256').write_text(''.join(hashlib.sha256((r/k).read_bytes()).hexdigest()+'  '+k+'\n' for k in files))
