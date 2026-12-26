from method import *
import shutil,tarfile,difflib
for line in (R/'before-data.sha256').read_text().splitlines():
 h,f=line.split();assert sha(R/f)==h
shutil.copytree(P/'source',R/'source',dirs_exist_ok=True)
p=R/'source/rdma/rdma_kv_main.cpp'
orig=p.read_text()
s=orig.replace('struct Options {','struct Options {\n    std::string admission="gate";')
s=s.replace('else if (name == "--pad-kib")','else if (name == "--admission") q.admission=value;\n        else if (name == "--pad-kib")')
s=s.replace('bool observed_window = false;', '''bool observed_window = false;
            const bool adapting=q.admission=="prior" || q.admission=="reuse";
            Require(adapting || q.admission=="two" || q.admission=="gate","unknown admission");
            Require((q.admission=="gate") || (q.read_batch_size>1 && !q.coalesce_reads && q.rule.horizon==3),"requires unmerged batched reads and 3-window TTL");
            struct Pending {std::size_t origin,bucket,group,hits; double expected; bool valid;};
            std::vector<Pending> pending;
            std::vector<double> samples[2], older(q.buckets);
            std::vector<std::size_t> cursor(q.buckets);
            const double priors[2]={PRIORS};
            double admission_weight=1.;std::size_t sample_count=0;
'''.replace('PRIORS',','.join(map(str,js(R/'prior.json')))))
s=s.replace('const auto representative = representatives.emplace(source.key, source.index).first->second;', '''if(adapting){
                            const auto key_bucket=source.key%q.buckets;
                            if(cursor[key_bucket]++%2) for(auto& a:pending)
                                if(a.valid && a.bucket==key_bucket) ++a.hits;
                        }
                        const auto representative = representatives.emplace(source.key, source.index).first->second;''')
s=s.replace('cluster.AdvanceWindow(op.window);','''cluster.AdvanceWindow(op.window);
                    while(!pending.empty() && pending.front().origin+3<=op.window){
                        const auto completed=pending.front();
                        auto& recent=samples[completed.group];
                        recent.push_back(std::min(1.,static_cast<double>(completed.hits)/std::max(1e-12,completed.expected)));
                        if(recent.size()>8) recent.erase(recent.begin());
                        pending.erase(pending.begin());
                    }''')
s=s.replace('const auto decision = ChooseSharedCopy','auto decision = ChooseSharedCopy')
s=s.replace('prediction_charge_ms += forecast.prediction_ms;', '''prediction_charge_ms += forecast.prediction_ms;
                        admission_weight=1.;sample_count=0;
                        if(q.admission!="gate"){
                            Require(predictions.size()==1,"single candidate required");
                            const auto b=predictions[0].bucket;
                            const std::size_t group=(older[b]>=20 && logical_bucket_gets[b]>=20)?1:0;
                            if(adapting){
                                pending.push_back({op.window,b,group,0,1.5*predictions[0].gets,true});
                                const auto& h=samples[group];sample_count=h.size();
                                double total=0;for(double val:h)total+=val;
                                if(q.admission=="prior") admission_weight=(3.*priors[group]+total)/(3.+static_cast<double>(h.size()));
                                else if(h.size()>=3) admission_weight=total/static_cast<double>(h.size());
                            } else admission_weight=static_cast<double>(group);
                            if(decision.apply && decision.benefit_ms*admission_weight<=q.rule.copy_ms)decision.apply=false;
                        }''')
s=s.replace('recent_gets.clear();','if(q.admission!="gate") older=logical_bucket_gets;\n                    recent_gets.clear();')
s=s.replace('else { ++offered_puts[op.key % q.buckets];','else { if(adapting) for(auto& a:pending) if(a.bucket==op.key%q.buckets)a.valid=false; ++offered_puts[op.key % q.buckets];')
s=s.replace(r'estimated_net_ms,prediction_ms\n',r'estimated_net_ms,prediction_ms,weight,samples\n').replace("<< decision.net_ms << ',' << forecast.prediction_ms", "<< decision.net_ms << ',' << forecast.prediction_ms << ',' << admission_weight << ',' << sample_count")
assert s.count('cursor[key_bucket]')==1 and s.count('pending.push_back')==1 and 'weight,samples' in s
p.write_bytes(s.encode())
(R/'admission.diff').write_text(''.join(difflib.unified_diff(orig.splitlines(True),s.splitlines(True))))
cfg=js(R/'main.json')
with tarfile.open(R/'build.tgz','w:gz') as t:
 t.add(R/'source',arcname='.')
 for c in cfg['cases']:
  for sub in ['inputs/workload.csv','inputs/plan.json','forecast/forecasts.csv']:
   t.add(R/c/sub,arcname=c+'/'+sub)
x=(P/'run.py').read_text()
x=x[:x.index('def prepare_command')]+'''def prepare_command(row):
    label=row['label'];case=row['case'];arm=row['arm']
    cmd=json.loads((root/('control.json' if arm=='none' else 'forecast.json')).read_text())
    cmd[0]=binary
    def setarg(k,v):cmd[cmd.index('--'+k)+1]=str(v)
    setarg('trace',f'{build}/{case}/inputs/workload.csv');setarg('output-dir',dst+'/'+label)
    if arm!='none':
        setarg('forecast-file',f'{build}/{case}/forecast/forecasts.csv')
        del cmd[cmd.index('--stress-ms'):cmd.index('--stress-ms')+2]
        cmd.extend(['--admission',arm])
    cal=json.loads((root/'rates56.json').read_text())[(case if case in ['persistent','transient'] else 'twitter-b')+'1024']
    for name,v in cal.items():setarg(name+'-cost-ms',v)
    return cmd+['--pad-kib','1024']
'''+x[x.index('class Shell:'):]
x=x[:x.index('    with cf.ThreadPoolExecutor(4) as transfers:')]
x=x.replace("coord.call(f'mkdir {dst}/{label}","msg=coord.call(f'mkdir {dst}/{label}").replace("stderr.log')\n                msg=coord.call(f'grep","stderr.log && grep")
(R/'run.py').write_text(x)
for k,arm in [('control','none'),('forecast','on')]:
 shutil.copyfile(R.parent/'cloud-cost55-20261222/commands'/f'b1-persistent-d0-{arm}.json',R/(k+'.json'))
(R/'deploy.py').write_text((P/'deploy.py').read_text().replace('timeout=300','timeout=900'))
(R/'frozen.sha256').write_text((R/'before-data.sha256').read_text()+''.join(sha(R/f)+'  '+f+'\n' for f in ['build.tgz','run.py','forecast.json','control.json','validate.py','offline.csv','admission.diff','patch.py']))

