"""Verify all measurements against server hashes. Optionally restore analysis folders."""
import csv, hashlib, json, sys, tarfile
from pathlib import Path

base = Path(__file__).resolve().parent
for study, phase in [('net','main')]:
    root = base / ('cloud-'+study+'510')
    folder = root / phase
    for line in (root/'frozen.sha256').read_text().splitlines():
        h, name = line.split()
        if hashlib.sha256((root/name).read_bytes()).hexdigest() != h:
            raise ValueError(name)
    jobs = json.loads((root/(phase+'.json')).read_text())['order']
    cases = {j['label']:j['case'] for j in jobs}
    ref = {p:h for h,p in (line.split() for line in sum([p.read_text().splitlines() for p in (folder/'archives').glob('*.sha256')],[]))}
    with (folder/'raw-files.csv').open() as f:
        rows = list(csv.DictReader(f))
    manifest = {a['label']+'/'+a['file']:(a['role'],int(a['bytes']),a['sha256']) for a in rows}
    if len(rows)!=len(cases)*(9) or ref!={k:v[2] for k,v in manifest.items()}:
        raise ValueError('Incomplete manifest')
    for archivefile in sorted((folder/'archives').glob('*.tgz'))+sorted((folder/'archives').glob('*.tar.xz')):
        role=archivefile.name.split('.')[0].rstrip('0123456789')
        with tarfile.open(archivefile) as archive:
            for m in archive:
                if m.isdir():continue
                if not m.isfile():raise ValueError(m.name)
                label, name = Path(m.name).parts
                data = archive.extractfile(m).read()
                if manifest.pop(label+'/'+name)!=(role,len(data),hashlib.sha256(data).hexdigest()):
                    raise ValueError(m.name)
                if '--restore' in sys.argv:
                    p = folder/cases[label]/'runs'/label/name
                    if folder not in p.resolve().parents:raise ValueError(p)
                    p.parent.mkdir(parents=True,exist_ok=True)
                    if p.exists():
                        if p.read_bytes()!=data:raise ValueError(p)
                    else:
                        with p.open('xb') as f:f.write(data)
    if manifest:raise ValueError('Missing records')
    print(study,phase,len(cases),'runs,',len(rows),'verified files',flush=True)



