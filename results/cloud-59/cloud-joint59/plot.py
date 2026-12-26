from method import *
import numpy as np
from matplotlib import pyplot as plt
from scipy.stats import t
d=R/'main';cases=js(R/'main.json')['cases'][:6]+['cdn']
values=read(d/'blocks.csv')
fig,axs=plt.subplots(1,2,figsize=(8.25,4.0),sharey=True)
for ax,arm,col,title in zip(axs,['prior','peak'],['#145876','#a74d16'],['Compared with Prior','Compared with Peak']):
 ax.axvline(0,lw=1.1,color='#40505c');ax.grid(axis='x',color='#d4dce1');ax.set_axisbelow(True)
 ax.axhline(.5,c='#ccd5d8',lw=.9)
 for j,c in enumerate(cases):
  diff=np.array([float(v['difference']) for v in values if v['case']==c and v['comparator']==arm]);y=6-j
  assert len(diff)==6
  ax.scatter(diff,y+np.linspace(-.14,.14,6),facecolors='white',edgecolors=col,s=14)
  ax.errorbar(diff.mean(),y,xerr=diff.std(ddof=1)/6**.5*t.ppf(.975,5),fmt='D',color=col,capsize=3,ms=5,lw=1.6)
 ax.set_title(title,fontsize=11,color='#253749',weight='bold')
 ax.set_yticks(range(6,-1,-1),['EAG 0','EAG 1','NHA 0','NHA 1','PRN 0','PRN 1','Mean'])
 ax.tick_params(length=0,pad=6,labelsize=10)
 for s in ax.spines.values():s.set_visible(False)
lo,hi=zip(*(ax.get_xlim() for ax in axs))
for ax in axs:ax.set_xlim(min(lo),max(hi))
fig.supxlabel('Time saved by Joint (ms per replay)',fontsize=11)
fig.tight_layout()
for ext in ['png','pdf']:fig.savefig(d/('joint.'+ext),dpi=320,bbox_inches='tight')

