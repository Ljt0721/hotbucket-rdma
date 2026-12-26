from pathlib import Path
import pandas as pd,numpy as np,matplotlib.pyplot as plt
p=Path('cloud-v1-531/analysis')
x=pd.read_csv(p/'primary.csv')
a=pd.read_csv(p/'paired.csv',index_col=0)
plt.rcParams.update({'font.size':10,'font.family':'DejaVu Sans','pdf.fonttype':42,'axes.spines.right':False,'axes.spines.left':False,'axes.spines.top':False,'axes.edgecolor':'#94a2a8','axes.labelcolor':'#183c54','text.color':'#183c54'})
fig,ax=plt.subplots(figsize=(7.4,3.5),layout='constrained')
ax.axvline(0,color='#7e8b91',lw=1,ls='--')
for i,z in x.iterrows():
 vals=a[str(i+1)].values
 ax.scatter(vals,i+np.linspace(-.19,.19,len(vals)),s=15,c='#97b4be',alpha=.9,edgecolor='none')
 ax.plot([z.lo,z.hi],[i,i],color='#143f55',lw=2.3)
 ax.scatter(z['mean'],i,c='#b94726',edgecolor='white',lw=.7,s=53,zorder=4)
ax.set_yticks(range(5),['Counts 10 − LSTM 10','Counts 10 − Counts 0.5','LSTM 10 − FF 10','Fixed eight − LSTM 10','No copy − LSTM 10'])
ax.set_ylim(4.58,-.62);ax.tick_params(axis='y',length=0)
ax.set_xlabel('Time saved by the second policy (ms per window)')
ax.grid(axis='x',lw=.4,color='#ced8dc');ax.set_axisbelow(True)
from matplotlib.lines import Line2D
ax.legend(handles=[Line2D([],[],marker='o',ls='',color='#97b4be',label='Scenario'),Line2D([],[],marker='o',ls='',color='#b94726',label='Mean'),Line2D([],[],color='#143f55',label='95% paired interval')],frameon=False,ncol=3,loc='lower center',bbox_to_anchor=(.43,1),fontsize=9.6)
for ext in ['pdf','png']:fig.savefig(p/('trial3.'+ext),dpi=360,bbox_inches='tight',pad_inches=.05)
