from pathlib import Path
import numpy as np,pandas as pd
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch
r=Path(__file__).parent/'evidence'
df=pd.read_csv(r/'means.csv');c=pd.read_csv(r/'pairs.csv')
def diff(i,p,w,a,b):
 f=c.query('trial==@i and phase==@p and wait==@w')
 t=f[(f.left==a)&(f.right==b)]
 if len(t):return t[['mean','lo','hi']].iloc[0].to_numpy()
 return -f[(f.left==b)&(f.right==a)][['mean','hi','lo']].iloc[0].to_numpy()
navy='#183c54';teal='#00776e';orange='#b54b26'
plt.rcParams.update({'font.size':10,'axes.spines.top':False,'axes.spines.right':False,'axes.labelcolor':navy,'axes.titlecolor':navy,'axes.titleweight':'bold','axes.titlepad':9,'text.color':navy,'axes.edgecolor':'#aabcbe','xtick.color':navy,'ytick.color':navy,'pdf.fonttype':42})
def save(n):
 for ext in ['png','pdf']:plt.savefig(r/(n+'.'+ext),dpi=360,bbox_inches='tight',pad_inches=.06)
 plt.close()
fig,ax=plt.subplots(figsize=(7.4,2.8))
ax.set_xlim(0,10);ax.set_ylim(0,4);ax.axis('off')
def box(x,y,w,h,txt,col,fc):
 ax.add_patch(FancyBboxPatch((x,y),w,h,boxstyle='round,pad=0.035,rounding_size=0.09',facecolor=fc,edgecolor=col,lw=1.2))
 ax.text(x+w/2,y+h/2,txt,ha='center',va='center',color=col,weight='bold',fontsize=10.3)
box(.1,2.94,9.8,.79,'Coordinator     Forecast → Place → Trim (trial 2) → Replay',navy,'#eaf0f5')
for i,count in enumerate([6,5,5]):
 x=.08+3.35*i
 ax.annotate('',(x+1.54,2.03),(x+1.54,2.93),arrowprops={'arrowstyle':'<->','color':navy,'lw':1.25})
 box(x,.38,3.08,1.6,'',teal,'#eef7f6')
 ax.text(x+1.54,1.64,'Memory host '+chr(65+i),fontsize=10.6,weight='bold',ha='center')
 for j in range(count):
  box(x+1.54-.215*count+.43*j,.87,.32,.36,'',teal,teal)
 ax.text(x+1.54,.54,str(count)+' services',ha='center',fontsize=9.7)
ax.text(6.25,2.41,'eRDMA',ha='center',backgroundcolor='white',fontsize=9)
ax.text(5,-.03,'Services share CPU and network resources on each host.',ha='center',fontsize=9.4)
save('deployment')
fig,axs=plt.subplots(1,2,figsize=(7.5,3.45),sharey=True,layout='constrained')
phases=[('main','sleep'),('main','event'),('half','sleep'),('half','event'),('quarter','sleep'),('quarter','event'),('large','sleep')]
for ax,left,title in zip(axs,['none','ridge'],['No copy minus LSTM','Ridge minus LSTM']):
 ax.axvline(0,c=navy,lw=1)
 for j,(p,w) in enumerate(phases):
  m,l,h=diff(1,p,w,left,'lstm')
  ax.errorbar(m,6-j,xerr=[[m-l],[h-m]],color=teal if w=='sleep' else orange,fmt='o' if w=='sleep' else 's',capsize=3,lw=1.6,ms=5)
 ax.set(ylim=(-.6,6.6),yticks=range(7),yticklabels=['Large · poll','¼ · event','¼ · poll','½ · event','½ · poll','Full · event','Full · poll'],xlabel='Time saved (ms/window)')
 ax.set_title(title,fontsize=11);ax.grid(axis='x',alpha=.18)
save('timing')
fig,axs=plt.subplots(1,2,figsize=(7.6,3.6),layout='constrained')
ax=axs[0]
for lab,arm,col,mark in [('Counts','last',navy,'o'),('LSTM','lstm',orange,'s'),('Feed-forward','ff',teal,'^')]:
 lags=[1,5,10,20] if arm=='last' else [5,10,20]
 a=df.query("phase=='age' and wait=='sleep'").set_index('arm')
 ax.plot(np.array(lags)/2,[a.loc[arm+'_'+str(j),'ms'] for j in lags],marker=mark,color=col,label=lab,lw=1.7)
ax.set(xticks=[.5,2.5,5,10],xlabel='Age of newest count (min)',ylabel='Mean time (ms/window)',ylim=(522,578));ax.legend(frameon=False,fontsize=8.8);ax.set_title('Full demand, small copies',fontsize=10.8);ax.grid(axis='y',alpha=.2)
ax=axs[1]
a=df.query("phase=='large' and trial==2").set_index('arm')
for i,arm in enumerate(['last_1','ff_20','lstm_20']):
 x=a.loc[arm,'ms'];y=a.loc[arm+'_gate','ms']
 ax.plot([i,i],[y,x],c='#95abae',lw=2)
 for t,m,col,lab,off in [(x,'s',orange,'Eight copies',4),(y,'o',teal,'Gated',-8)]:
  ax.scatter(i,t,marker=m,c=col,label=lab if not i else None,zorder=3)
  ax.text(i,t+off,f'{t:.1f}',ha='center',fontsize=9)
ax.axhline(a.loc['none','ms'],ls='--',c=navy,lw=1.2,label='No copy')
ax.set_title('Full demand, 1 MiB copies',fontsize=10.8);ax.set(xticks=range(3),xticklabels=['Counts\n0.5 min','Feed-forward\n10 min','LSTM\n10 min'],xlim=(-.42,2.42),ylim=(544,647),ylabel='Mean time (ms/window)')
ax.legend(loc='upper center',bbox_to_anchor=(.5,-.155),frameon=False,ncol=3,fontsize=7.7,handletextpad=.2,columnspacing=.45)
save('age')



