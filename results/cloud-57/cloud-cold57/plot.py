from method import *
import pandas as pd, numpy as np
from matplotlib import pyplot as plt
from scipy.stats import t
d=R/'main'
p=pd.read_csv(d/'pairs.csv')
fig,axs=plt.subplots(1,2,figsize=(8.1,3.85),sharey=True)
for ax,arm,col,title in zip(axs,['gate','none'],['#135b83','#ae5018'],['Compared with Gate','Compared with no copy']):
 ax.axvline(0,lw=1.2,color='#40505c');ax.grid(axis='x',color='#d4dce1');ax.set_axisbelow(True)
 ax.axhline(2.5,c='#ccd5d8',lw=.8)
 for j,c in enumerate(['reag80','rnha80','rprn80','reag15','rnha15','rprn15']):
  g=p[p.case==c];y=5-j
  diff=g[arm]-g.prior
  ax.scatter(diff,y+np.linspace(-.14,.14,6),facecolors='white',edgecolors=col,s=14)
  ax.errorbar(diff.mean(),y,xerr=diff.sem()*t.ppf(.975,5),fmt='D',color=col,capsize=3,ms=5,lw=1.6)
 ax.set_title(title,fontsize=11,color='#253749',weight='bold')
 ax.set_yticks(range(5,-1,-1),['EAG · 80','NHA · 80','PRN · 80','EAG · 15','NHA · 15','PRN · 15'])
 ax.tick_params(length=0,pad=6,labelsize=10)
 for s in ax.spines.values():s.set_visible(False)
fig.supxlabel('Time saved by Prior (ms per replay)',fontsize=11)
fig.tight_layout()
for ext in ['png','pdf']:fig.savefig(d/('cold.'+ext),dpi=320,bbox_inches='tight')

