const auto b=predictions.at(0).bucket;
Require(history.size()==6 && !replicated[b] && batches.size()==4,"history mismatch");
Require(b==static_cast<std::size_t>(std::max_element(history.back().begin(),history.back().end())-history.back().begin()) && history.back()[b]>=10,"candidate mismatch");
double x[6];for(int j=0;j<6;j++)x[j]=history[j][b]/128.;
std::size_t home=b%3,target=3;
int totals[3]={};
for(auto& batch:batches)for(auto& ob:batch)totals[ob.bucket%3]++;
for(std::size_t j=0;j<3;j++)if(j!=home && (target==3 || totals[j]<totals[target]))target=j;
relief=0;
for(auto& batch:batches){
 int u[3]={},n=0;
 for(auto& ob:batch){u[ob.bucket%3]++;if(ob.bucket==b)n++;}
 relief+=*std::max_element(u,u+3);u[home]-=n/2;u[target]+=n/2;relief-=*std::max_element(u,u+3);
}
MODEL
double gross=relief*life*.317509,quote=7.547636709876544;
SharedRuleDecision decision{q.admission=="always" || gross>quote,b,target,history.back()[b],1.,gross,quote,gross-quote};
net_prediction=life;
