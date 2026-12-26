"""Run from a checkout with the compact the node selection study archive. Standard library only."""
from pathlib import Path
import sys,csv,json,statistics as st,math
from collections import defaultdict,Counter
from itertools import groupby
R=Path(__file__).resolve().parent
D=R.parents[1]/'results/cloud-56/cloud-payload56'
sys.path.insert(0,str(D/'auditlib'))
from analyze_shared_model_kv import shared_choice,reproject_read_loads
def rows(f):
    with f.open(newline='') as file:return list(csv.DictReader(file))
def save(f,x):
    with (R/f).open('w',newline='') as file:
        w=csv.DictWriter(file,fieldnames=list(x[0]));w.writeheader();w.writerows(x)
def inputs(case):
    p=D/case;windows=[];pred=defaultdict(list)
    for v in rows(p/'inputs/workload.csv'):
        if v['operation']=='WINDOW':
            assert len(windows)==int(v['window'])
            windows.append([])
        elif windows:windows[-1].append((v['operation']=='GET',int(v['key'])%80))
        else:assert v['operation']=='CREATE'
    for v in rows(p/'forecast/forecasts.csv'):pred[int(v['window'])].append(v)
    assert all(len(v)==1 for v in pred.values())
    return windows,pred,json.loads((p/'inputs/plan.json').read_text())

def replay(windows,pred,plan,rule):
    history=defaultdict(list);pending={};cursor=Counter();live={};uses={};acts=[];audit=[]
    peak=0;charge=0;previous=Counter()
    for t,requests in enumerate(windows):
        live={b:v for b,v in live.items() if t<v[0]+3}
        if t-3 in pending:
            b,repeat,start,expected=pending.pop(t-3)
            n=0
            for read,bucket in (op for win in windows[t-3:t] for op in win):
                if bucket!=b:continue
                if not read:break
                n+=1
            delivered=(n+start%2)//2
            history[repeat].append((t-3,min(1.,delivered/max(expected,1.e-12))))
        if t in pred and rule!='none':
            forecasts=pred[t];f=forecasts[0];charge+=float(f['prediction_ms'])
            b=int(f['bucket']);repeat=(previous[b]>=20 and gets[b]>=20)
            pending[t]=(b,repeat,cursor[b],1.5*float(f['predicted_gets']))
            reads=reproject_read_loads(gets,counts,[j in live for j in range(80)],3)
            best=shared_choice(plan,forecasts,gets,puts,reads,writes,live)
            hist=history[repeat][-8:]
            assert all(u+3<=t for u,_ in hist)
            ratios=[r for _,r in hist]
            mu=st.mean(ratios) if ratios else None
            sd=st.stdev(ratios) if len(ratios)>1 else None
            weight=1.
            if rule=='two-hot':weight=float(repeat)
            if rule in ('reuse','risk') and len(hist)>=3:
                weight=max(0.,mu-(sd if rule=='risk' else 0.))
            accept=bool(best and best['benefit']*weight>plan['copy_cost_ms'])
            if accept:
                assert best['bucket']==b
                live[b]=t,best['target'];acts.append([t,b,best['target']]);uses[t]=0
            audit.append(dict(window=t,bucket=b,repeat=int(repeat),samples=len(hist),mean=mu,sd=sd,weight=weight,
                              baseline_benefit=best['benefit'] if best else None,accepted=int(accept)))
        if t:previous=Counter(dict(enumerate(gets)))
        gets=[0]*80;puts=[0]*80;counts=[[0]*3 for _ in range(80)];writes=[0]*3
        for read,group in groupby(requests,key=lambda v:v[0]):
            load=[0]*3
            for i,(_,b) in enumerate(group):
                home=b%3
                if not read:
                    live.pop(b,None);puts[b]+=1;writes[home]+=1;continue
                if i and i%32==0:peak+=max(load);load=[0]*3
                node=home
                if b in live and cursor[b]%2:
                    born,node=live[b];uses[born]+=1
                cursor[b]+=1;gets[b]+=1;counts[b][node]+=1;load[node]+=1
            peak+=max(load)
    for x in audit:x['served_after_decision']=uses.get(x['window'])
    return dict(actions=acts,uses=uses,peak=peak,forecast=charge,audit=audit)
def main():
    rates=json.loads((D/'rates.json').read_text());orig=rows(D/'main/runs.csv')
    output=[];decisions=[];tested=0;matched=0
    for case in ['persistent','transient','twitter-b']:
        windows,pred,plan=inputs(case)
        for kib in [0,1024,4096]:
            rates0=rates[case+str(kib)]
            plan.update({k+'_cost_ms':v for k,v in rates0.items()})
            for rule in ['none','gate','two-hot','reuse','risk']:
                v=replay(windows,pred,plan,rule)
                if rule=='none':base=v['peak']
                if rule in ('none','gate'):
                    arm='none' if rule=='none' else 'on'
                    ref=[x for x in orig if x['case']==case and int(x['kib'])==kib and x['arm']==arm]
                    assert len(ref)==7
                    for x in ref:
                        assert v['actions']==[[int(z) for z in a] for a in json.loads(x['actions'])],(case,kib,rule)
                        assert sum(v['uses'].values())==int(x['replica_gets'])
                        assert list(v['uses'].values()).count(0)==int(x['unused'])
                        assert abs(v['forecast']-float(x['forecast_ms']))<.0001
                        matched+=1
                for t in pred:
                    # Neither the current requests nor subsequent forecasts can change this choice.
                    if rule=='none':continue
                    short=replay(windows[:t]+[[]],{u:f for u,f in pred.items() if u<=t},plan,rule)
                    assert short['actions']==[a for a in v['actions'] if a[0]<=t]
                    tested+=1
                key=dict(case=case,kib=kib,rule=rule)
                for a in v['audit']:decisions.append(dict(**key,**a))
                gain=(base-v['peak'])*rates0['read']-len(v['actions'])*rates0['copy']-v['forecast']
                output.append(dict(**key,copies=len(v['actions']),unused=list(v['uses'].values()).count(0),
                    redirected=sum(v['uses'].values()),peak_reduction=base-v['peak'],model_net_ms=gain,actions=json.dumps(v['actions'])))
                print(case,kib,rule,len(v['actions']),list(v['uses'].values()).count(0),sum(v['uses'].values()),round(gain,2))
    save('screen.csv',output);save('decisions.csv',decisions)
    print('Archived matches',matched,'prefix tests',tested)
if __name__=='__main__':main()

