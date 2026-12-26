from util511 import *
import numpy as np,pandas as pd
import matplotlib.pyplot as plt
z=pd.read_csv(R/'opportunities.csv')
f,ax=plt.subplots(1,2,figsize=(8.4,3.45),gridspec_kw={'width_ratios':[1,1.6]},layout='constrained')
for j,(u,c,col) in enumerate([(pd.read_csv(R/'reag.csv'),'EAG training','#174564'),(z,'NHA + PRN test','#c25e29')]):
 counts=np.bincount(u.life,minlength=4)
 x=np.arange(4)+.19*(2*j-1)
 ax[0].bar(x,counts/len(u)*100,.36,label=c,color=col)
ax[0].set(xticks=range(4),ylabel='Share of opportunities (%)',xlabel='Observed hot windows',ylim=(0,100))
ax[0].legend(frameon=False,loc='upper left',fontsize=9)
ax[1].axvline(9.5,c='#aaa',lw=1,ls='--')
for k,col,marker in [('life','#1a2631','o'),('ridge','#c05b22','v'),('tree','#087c70','s'),('lstm','#725396','x')]:
 ax[1].plot(np.arange(1,28),z[k],marker=marker,markersize=4,color=col,lw=1 if k!='life' else 0,label={'life':'Observed','ridge':'Ridge','tree':'Tree','lstm':'LSTM'}[k])
ax[1].set(yticks=range(4),ylabel='Hot windows',xlabel='Opportunity in replay order',xticks=[1,5,9,10,15,20,25,27],ylim=(-.15,3.55))
ax[1].text(4,3.19,'NHA',fontsize=9);ax[1].text(17,3.19,'PRN',fontsize=9)
ax[1].legend(loc='lower center',bbox_to_anchor=(.5,1),frameon=False,ncol=4,fontsize=8.4,columnspacing=.7)
for a in ax:
 a.spines[['top','right']].set_visible(False);a.tick_params(labelsize=9);a.grid(axis='y',alpha=.15)
for ext in ['png','pdf']:f.savefig(R/('lifetime.'+ext),dpi=300,bbox_inches='tight')
