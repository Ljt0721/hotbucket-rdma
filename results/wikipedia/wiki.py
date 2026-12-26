from pathlib import Path
import hashlib, shutil,sys,platform
import torch,numpy,pandas
out=Path(__file__).resolve().parent
src=Path('cloud/analysis')
print(platform.platform(),sys.version,torch.__version__,numpy.__version__,pandas.__version__,torch.cuda.get_device_name() if torch.cuda.is_available() else 'cpu',flush=True)
assert not (out/'logs').exists(), 'Use a fresh output directory to preserve the previous run.'
dest=out/'analysis'
dest.mkdir(exist_ok=True)
for f in ['wiki_buckets_B256.npz','wiki_buckets_B512.npz','wiki_gate.py']:
    shutil.copyfile(src/f,dest/f)
    print(f,hashlib.sha256((dest/f).read_bytes()).hexdigest(),flush=True)
p=dest/'wiki_gate.py'
code=p.read_text(encoding='utf8').replace('        net = best[1]',"""            torch.save(m.state_dict(),LOG/f'wiki_{N}_{h}_{wh}.pt')
        net = best[1]
        torch.save(net.state_dict(),LOG/f'selected_{N}.pt')""")
exec(compile(code,str(p),'exec'),dict(__file__=str(p),__name__='__main__'))
