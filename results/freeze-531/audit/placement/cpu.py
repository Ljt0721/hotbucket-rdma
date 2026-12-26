from pathlib import Path
import subprocess
p=Path('cloud-v1-531');r=Path(__file__).parent
src=p/'source/rdma';s=(src/'v1_gate_main.cpp').read_text(encoding='utf8')
def between(a,b):return s[s.index(a):s.index(b,s.index(a)+len(a))]
t='#include <bits/stdc++.h>\n#include "v1_models.hpp"\n'+between('void Require','struct Args')+between('constexpr int B = 256','int Run(')
t+="""
int main(int argc,char** argv){
V1Models models[3];const int lag_of[3]={5,10,20};models[2].Load("cloud-v1-531/inputs/m20.bin");
std::cout<<"label,index,t,position,arm,requests,replica_reads,replica_writes,copies,busiest_requests,reads\\n";
for(int z=1;z<argc;z++){
auto in=ReadInput(argv[z]);const int entities=in.entities;
struct Request {std::uint16_t bucket;bool write;std::uint32_t entity;};
for(int index=0;index<in.count;index++){
"""+between('const auto& w = in.windows[index]','if (index == 0)')+"""
for(int pos=0;pos<6;pos++){
int arm=w.order[pos];
"""+between('std::vector<Copy> plan;','const double plan_ms').replace('a.nodes','16')+"""
int ar[B]={}, dst[B],rr=0,rw=0,peak=0,reads=0;
std::fill(dst,dst+B,-1);for(auto c:plan) dst[c.bucket]=c.target;
for(size_t i=0;i<requests.size();i+=64){
int loads[16]={};
for(size_t j=i;j<std::min(i+64,requests.size());j++){
auto q=requests[j];int b=q.bucket,h=in.node_of[b];
if(q.write){loads[h]++;if(dst[b]>=0){rw++;loads[dst[b]]++;}}
else{reads++;if(dst[b]>=0 && ar[b]++%2){loads[dst[b]]++;rr++;}else loads[h]++;}
}
peak+=*std::max_element(loads,loads+16);
}
std::cout<<std::filesystem::path(argv[z]).stem().string()<<','<<index<<','<<w.t<<','<<pos<<','<<policy.name<<','<<requests.size()<<','<<rr<<','<<rw<<','<<plan.size()<<','<<peak<<','<<reads<<'\\n';
}}}}
"""
(r/'cpu.cpp').write_text(t)
subprocess.run(['g++','-std=c++17','-static','-O2','-I',str(src),str(r/'cpu.cpp'),str(src/'v1_models.cpp'),'-o',str(r/'cpu.exe')],check=True)
with (p/'expected.csv').open('wb') as f:subprocess.run([str(r/'cpu.exe'),*map(str,sorted((p/'inputs').glob('*s531*.bin')))],stdout=f,check=True)

