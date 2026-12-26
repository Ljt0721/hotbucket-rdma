from pathlib import Path
import sys,json,csv
root=Path('cloud-four-policy-20261207-122245')
sys.path.insert(0,str(root.resolve()))
import analyze_shared_model_kv as a
original=a.shared_choice
rows=[]
def compare(plan,forecasts,*args):
    chosen=original(plan,forecasts,*args)
    eligible=original(dict(plan,copy_cost_ms=-1e12),forecasts,*args)
    free=original(dict(plan,copy_cost_ms=0),forecasts,*args)
    rows.append([case,model,block,forecasts[0]['window'],int(bool(eligible)),int(bool(free)),int(bool(chosen)),plan['copy_cost_ms'],eligible['benefit'] if eligible else ''])
    return chosen
a.shared_choice=compare
for r in a.read_csv(root/'all-runs.csv'):
    case,model,block=r['case'],r['model'],int(r['block'])
    if block<0 or model not in ('recent-window','survival-lstm'):continue
    base=root/case
    plan=json.loads((base/'inputs/plan.json').read_text())
    a.audit_decisions(base/'runs'/r['label'],a.read_csv(base/'forecasts'/model/'forecasts.csv'),plan)
with Path(__file__).with_name('gate.csv').open('w',newline='') as f:
    w=csv.writer(f);w.writerow('case model block window eligible free applied C best_benefit'.split());w.writerows(rows)
import pandas as pd
df=pd.read_csv(Path(__file__).with_name('gate.csv'))
print(df.groupby(['case','model']).agg({'eligible':'sum','applied':'sum','free':'sum','window':'count','C':'mean'}))
print(df.query('eligible==1 and applied==0').head())
