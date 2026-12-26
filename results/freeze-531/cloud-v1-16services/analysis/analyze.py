"""Pre-registered analysis of the v1 timed trial (PROTOCOL_CN.md, section 4). Run inside the science kernel."""
import io, json, tarfile, numpy as np, pandas as pd
from pathlib import Path
from scipy import stats
ARMS = ['ewma', 'ridge', 'feed_forward', 'lstm', 'reference']; ALL = ['none', 'none_repeat'] + ARMS
def read_all(folder, labels=None):
    W, C, B, K = [], [], [], []
    for f in sorted(Path(folder).glob('*.tgz')):
        lab = f.stem
        if lab.startswith('smoke') or (labels is not None and lab not in labels): continue
        ph, wait, b, s = lab.split('-'); meta = dict(phase=ph, wait=wait, block=int(b[1:]), scenario=int(s[1:]))
        with tarfile.open(f) as t:
            get = lambda n: pd.read_csv(io.BytesIO(t.extractfile(f'{lab}/{n}.csv').read())).assign(**meta)
            out = t.extractfile(f'{lab}/stdout.log').read().decode(); assert 'run_complete=1' in out and 'failures=0' in out, lab
            W.append(get('windows').assign(verified=int([x for x in out.split('\n') if x.startswith('verified_reads=')][0].split('=')[1]))); C.append(get('copies')); K.append(get('calibration'))
            g = get('batches'); g['sq'] = g.ms * g.busiest_requests; g['qq'] = g.busiest_requests ** 2
            B.append(g.groupby(['phase', 'wait', 'block', 'scenario', 'arm']).agg(n=('ms', 'size'), ms=('ms', 'sum'), q=('busiest_requests', 'sum'), sq=('sq', 'sum'), qq=('qq', 'sum'), busy=('busiest_ms', 'sum'), mm=('ms', lambda v: float((v ** 2).sum()))).reset_index())
    return [pd.concat(x, ignore_index=True) for x in (W, C, B, K)]
def ci(v):
    v = np.asarray(v, float); n = len(v); m = v.mean(); h = stats.t.ppf(.975, n - 1) * v.std(ddof=1) / n ** .5; return m, m - h, m + h, stats.ttest_1samp(v, 0).pvalue, int((v > 0).sum())
def total(W): return W.plan_ms + W.copy_ms + W.serve_ms
def table(W, phase, wait):
    w = W[(W.phase == phase) & (W.wait == wait)].copy(); w['total'] = total(w); s = w.groupby(['scenario', 'arm'])[['plan_ms', 'copy_ms', 'serve_ms', 'total', 'busiest_requests']].mean().unstack(); r = []
    for a in ALL:
        d = s['total']['none'] - s['total'][a]; g = s['serve_ms']['none'] - s['serve_ms'][a]; m = ci(d) if a != 'none' else (0, 0, 0, np.nan, 0)
        r.append(dict(phase=phase, wait=wait, arm=a, plan=s['plan_ms'][a].mean(), copy=s['copy_ms'][a].mean(), serve=s['serve_ms'][a].mean(), total=s['total'][a].mean(), saving=m[0], lo=m[1], hi=m[2], p=m[3], wins=m[4], pct=100 * m[0] / s['total']['none'].mean(), gross=g.mean(), model_units=(s['busiest_requests']['none'] - s['busiest_requests'][a]).mean()))
    return pd.DataFrame(r), s
def contrast(s, slower, faster): return ci(s['total'][slower] - s['total'][faster])
