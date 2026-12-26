from pathlib import Path
import numpy as np,pandas as pd
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import shutil,sys
from matplotlib.lines import Line2D
out=Path(__file__).resolve().parent
plt.rcParams.update({'font.size':10,'font.family':'DejaVu Sans','axes.spines.top':False,'axes.spines.right':False,'axes.spines.left':False,'axes.spines.bottom':False,'axes.axisbelow':True,'text.color':'#172e40','axes.labelcolor':'#172e40','xtick.color':'#172e40','ytick.color':'#172e40','xtick.major.size':0,'ytick.major.size':0,'pdf.fonttype':42})
blue='#175583';amber='#b04b15';teal='#00756d'
def save(fig,folder,name):
 for ext in ('pdf','png'):
  p=folder/(name+'.'+ext)
  fig.savefig(p,dpi=320,bbox_inches='tight',pad_inches=.1)
  shutil.copyfile(p,out/p.name)
 plt.close(fig)
if 'payload' in sys.argv:
 r=Path('cloud-payload56/main')
 d=pd.read_csv(r/'runs.csv').query('block>=0')
 fig,axes=plt.subplots(1,3,figsize=(8,3.7),sharey=True)
 for ax,c,name in zip(axes,['persistent','transient','twitter-b'],['Persistent','Transient','Twitter B']):
  p=d[d.case==c].pivot(index=['kib','block'],columns='arm',values='total_ms')
  ax.grid(axis='y',c='#d6e0e5');ax.axhline(0,c='#526675',lw=1)
  for j,k in enumerate([0,1024,4096]):
   g=p.loc[k]
   for dx,col,y in [(-.13,blue,g.off-g.on),(.13,amber,g['none']-g.on)]:
    ax.scatter(j+dx+np.linspace(-.065,.065,6),y,facecolor='white',edgecolor=col,s=14)
    ax.errorbar(j+dx,y.mean(),yerr=y.sem()*2.5705818356,color=col,marker='D',capsize=4,lw=1.6,ms=5)
  ax.set_xticks([0,1,2],['0','1','4']);ax.set_xlim(-.5,2.5);ax.set_title(name,weight='bold',fontsize=11)
 axes[0].set_ylabel('Time saved by calibrated gate (ms)')
 fig.supxlabel('Added value per bucket (MiB)',y=.14,fontsize=10)
 fig.legend([Line2D([],[],marker='D',color=x) for x in [blue,amber]],['Relative to gate off','Relative to no copy'],loc='lower center',ncol=2,frameon=False)
 fig.subplots_adjust(bottom=.25,top=.89,wspace=.06)
 save(fig,r,'payload')
if 'node' in sys.argv:
 r=Path('cloud-node56/main')
 d=pd.read_csv(r/'regions.csv').query("metric=='total_ms'")
 fig,ax=plt.subplots(figsize=(7.7,3.9))
 ax.grid(axis='x',c='#d6e0e5');ax.axvline(0,color='#526675',lw=1.1)
 for shift,m,col,marker in [(.21,'last',amber,'s'),(0,'ewma',teal,'o'),(-.21,'lstm',blue,'D')]:
  g=d[d.model==m].sort_values('case')
  ax.errorbar(g['mean'],np.arange(3,-1,-1)+shift,xerr=g.hi-g['mean'],fmt=marker,ms=5,color=col,capsize=3,lw=1.55,label='Last' if m=='last' else m.upper())
 ax.set_yticks([3,2,1,0],['Region 2','Region 3','Region 6','Region 7'])
 ax.set_ylim(-.55,3.55);ax.set_xlabel('Global minus node-first time (ms per replay)')
 ax.legend(ncol=3,frameon=False,loc='lower center',bbox_to_anchor=(.5,1))
 save(fig,r,'node')

