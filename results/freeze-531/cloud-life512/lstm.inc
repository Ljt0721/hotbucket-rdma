double hidden[8]={},cell[8]={};
auto sig=[](double v){return 1./(1.+std::exp(-v));};
for(double input:x){
 double g[32];
 for(int j=0;j<32;j++){
  g[j]=wi[j]*input+bi[j]+bh[j];
  for(int k=0;k<8;k++)g[j]+=wh[j*8+k]*hidden[k];
 }
 for(int j=0;j<8;j++){
  cell[j]=sig(g[8+j])*cell[j]+sig(g[j])*std::tanh(g[16+j]);
  hidden[j]=sig(g[24+j])*std::tanh(cell[j]);
 }
}
life=bo[0];for(int j=0;j<8;j++)life+=hidden[j]*wo[j];
}
life=std::clamp(life,0.,3.);
