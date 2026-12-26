from util511 import *
import tarfile,shutil,difflib
phase=sys.argv[1];assert phase in ['cal','main'] and not (R/phase).exists()
check(R/'design.sha256')
root=R/(phase+'-source')
shutil.copytree(P/'source',root,dirs_exist_ok=True)
p=root/'rdma/rdma_kv_main.cpp';orig=p.read_text()
s=orig[:orig.index('        Require(q.pad_kib<=4096')]+'''
        for(std::size_t i=9;i<27;++i){
            std::vector<std::uint8_t> pad((i<18?1:4)*1024*1024,0x5a);
            Require(cluster.Create(1000000000ULL+i,pad)==KvStatus::Ok,"cold preload failed");
        }
'''+orig[orig.index('        const auto batch_started'):]
s=s.replace('Require(peak_mode || adapting ||','Require(q.admission=="always" || q.admission=="analytic" || q.admission=="ridge" || q.admission=="tree" || q.admission=="forest" || peak_mode || adapting ||')
code=(R/'models.inc').read_text() if phase=='main' else ''
s=s[:s.index('                        auto decision = ChooseSharedCopy')]+'''
                        Require(predictions.size()==1,"one candidate");
                        const auto b=predictions[0].bucket;
                        const auto home=b%3;
                        Require(!replicated[b] && logical_bucket_gets[b]==24 && b<27,"candidate history");
                        const double x0=b<9?0.:(b<18?1.:4.);
                        const double x1=node_reads[home]/2.;
                        const double x2=x1-std::max(x1-6.,(32.-x1)/2.+6.);
                        const double quote=x0==0?.8534465:(x0==1?9.039273:34.120012);
                        const double gross=6*.317509*x2;
                        double score=0.;
                        if(q.admission=="always")score=1.;
                        else if(q.admission=="analytic")score=gross-quote;
                        '''+code+'''
                        else throw std::runtime_error("unexpected arm");
                        SharedRuleDecision decision{score>0,b,(home+1)%3,24.,1.,gross,quote,gross-quote};
                        net_prediction=score;
                        relief=static_cast<int>(x2);
'''+s[s.index('                        if (decision.apply) {'):]
s=s.replace('weight,samples,relief,net_prediction_ms','weight,samples,relief,score')
p.write_bytes(s.encode())
(R/(phase+'.diff')).write_text(''.join(difflib.unified_diff(orig.splitlines(True),s.splitlines(True))))
with tarfile.open(R/(phase+'.tgz'),'w:gz') as t:
 t.add(root,arcname='.')
 for c in js(R/(phase+'.json'))['cases']:
  for k in ['inputs/workload.csv','inputs/plan.json','forecast/forecasts.csv']:t.add(R/c/k,arcname=c+'/'+k)
files=['design.sha256',phase+'.tgz',phase+'.diff']+(['models.inc','models.pkl','cal/pairs.csv','cal/labels.csv'] if phase=='main' else [])
(R/(phase+'.sha256')).write_text((R/'design.sha256').read_text()+''.join(sha(R/k)+'  '+k+'\n' for k in files))
