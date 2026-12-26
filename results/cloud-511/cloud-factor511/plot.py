from util511 import *
from matplotlib import pyplot as plt
from matplotlib.colors import TwoSlopeNorm
import pandas as pd
import numpy as np
d=R/'main'
x=pd.read_csv(d/'labels.csv')
v=x.groupby(['mib','duration','load']).mean_ms.mean()
limit=max(abs(v));norm=TwoSlopeNorm(vmin=-limit,vcenter=0,vmax=limit)
fig,axs=plt.subplots(1,3,figsize=(8.1,3.34))
for ax,m in zip(axs,[0,1,4]):
 g=v.loc[m].unstack().sort_index(ascending=False)
 ax.imshow(g.values,norm=norm,cmap='RdBu',aspect='equal')
 for j in range(3):
  for i in range(3):
   z=g.iloc[j,i]
   ax.text(i,j,format(z,'+.1f'),ha='center',va='center',color='white' if abs(z)>.56*limit else '#122538',fontsize=11,weight='bold')
 ax.set_title(f'{m} MiB added',fontsize=12,weight='bold',color='#18374a')
 ax.set_xticks(range(3),g.columns);ax.set_yticks(range(3),g.index)
 ax.tick_params(length=0,pad=5)
 for edge in ax.spines.values():edge.set_visible(False)
axs[0].set_ylabel('Hot windows remaining')
fig.supxlabel('Source reads per batch of 32',fontsize=11)
fig.tight_layout()
for ext in ['png','pdf']:fig.savefig(d/('factors.'+ext),dpi=300,bbox_inches='tight')
plt.close(fig)
fig,axs=plt.subplots(1,2,figsize=(8,3.65))
b=pd.read_csv(d/'blocks.csv')
for ax,k,col in zip(axs,['analytic','none'],['#185779','#a84f22']):
 y=b[k]-b.forest
 ax.axhline(0,color='#263e4b',lw=1)
 ax.vlines(range(1,7),0,y,color=col,lw=2)
 ax.scatter(range(1,7),y,color=col,s=36)
 ax.axhline(y.mean(),color=col,ls='--')
 ax.set_xticks(range(1,7));ax.set_title('Analytic minus Forest' if k=='analytic' else 'None minus Forest',weight='bold')
 ax.grid(axis='y',alpha=.25)
 for edge in ax.spines.values():edge.set_visible(False)
lo,hi=zip(*(ax.get_ylim() for ax in axs))
for ax in axs:ax.set_ylim(min(lo),max(hi))
axs[0].set_ylabel('Time saved per replay (ms)')
fig.supxlabel('Measured block',fontsize=11)
fig.tight_layout()
for ext in ['png','pdf']:fig.savefig(d/('timing.'+ext),dpi=300,bbox_inches='tight')
