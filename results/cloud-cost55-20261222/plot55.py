from pathlib import Path
import numpy as np,pandas as pd
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.ticker import MaxNLocator
from matplotlib.lines import Line2D
r=Path(__file__).resolve().parent
a=pd.read_csv(r/'summary.csv');b=pd.read_csv(r/'pairs.csv')
plt.rcParams.update({'font.family':'DejaVu Sans','font.size':12,'axes.spines.top':False,'axes.spines.right':False,'axes.spines.left':False,'axes.spines.bottom':False,'text.color':'#18354c','ytick.color':'#284153','xtick.color':'#284153'})
fig,axs=plt.subplots(2,1,figsize=(8.15,6.7))
fig.subplots_adjust(left=.115,right=.972,bottom=.155,top=.94,hspace=.45)
for ax,(title,case,col) in zip(axs,[('Persistent demand','persistent','#126960'),('Transient demand','transient','#34598d')]):
 q=a[a.case==case].sort_values('delay')
 ax.set_title(title,loc='left',weight='bold',fontsize=14,pad=8)
 ax.axhline(0,color='#465666',lw=1.15,zorder=1)
 ax.set_axisbelow(True);ax.grid(axis='y',color='#dfE5EA',lw=.7)
 ax.set_xlim(-2.2,32.2);ax.set_xticks(q.delay)
 ax.yaxis.set_major_locator(MaxNLocator(nbins=5,steps=[1,2,2.5,5,10]))
 ax.tick_params(length=0,pad=6)
 for row in q.itertuples():
    points=b[(b.case==case)&(b.delay==row.delay)].sort_values('block').diff_ms.to_numpy()
    ax.scatter(row.delay+np.linspace(-.95,.95,6),points,facecolor='#fbfcfd',edgecolor=col,s=24,lw=1,zorder=2)
    ax.errorbar(row.delay,row.diff_ms,yerr=row.hi-row.diff_ms,capsize=5,color=col,lw=2.1,zorder=4,fmt='D',ms=6)
 ax.set_ylabel('Off − on (ms)')
 ax.margins(y=.13)
axs[1].set_xlabel('Added delay per installation (ms)',labelpad=6)
fig.legend(handles=[Line2D([],[],marker='o',ms=5,markerfacecolor='white',color='#18354c',linestyle='',label='Individual pair'),Line2D([],[],marker='D',ms=6,color='#18354c',label='Mean and 95% paired interval')],loc='lower center',ncol=2,frameon=False,fontsize=11)
fig.savefig(r/'cost55.png',dpi=320)
fig.savefig(r/'cost55.pdf')
plt.close(fig)

