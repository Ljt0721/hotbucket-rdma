from pathlib import Path
import pandas as pd
out=Path(__file__).resolve().parent
a=pd.read_csv(out/'pairs.csv').query('salt==0 and N==16 and k==8')
b=a.merge(pd.read_csv(out/'audit.csv'),on=['month','region','day'],validate='many_to_one')
rows=[]
for month,x in b.groupby('month'):
    for cut in ['all','complete']+list(range(17,22)):
        g=x if cut=='all' else x[x.empty_minutes==0] if cut=='complete' else x[x.day!=cut]
        q=g.pivot(index=['region','day'],columns=['model','rule'],values='saving')
        v=q.mean()
        rows.append([month,cut,len(q),v['lstm','node_aware']-v['lstm','thesis'],v['lstm','node_aware']-v['ridge_nb','node_aware']])
df=pd.DataFrame(rows,columns='month excluded_date_or_subset n policy_gain LminusR'.split())
df.to_csv(out/'coverage.csv',index=False)
print(df)
