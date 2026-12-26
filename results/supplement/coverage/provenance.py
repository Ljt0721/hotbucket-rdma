from pathlib import Path
import ast,hashlib,zipfile
import pandas as pd,numpy as np
out=Path(__file__).resolve().parent
regions=ast.literal_eval(next(n.value for n in ast.parse(Path('cloud/ais/ais_prep.py').read_text(encoding='utf8')).body if isinstance(n,ast.Assign) and n.targets[0].id=='REGIONS'))
records=[];checks=[]
for m,folder in [('01',Path('cloud/ais')),('07',Path('cloud/round3/ais_july'))]:
    manifest=pd.read_csv(folder/'data/manifest.csv')
    assert len(manifest)==21 and manifest.file.nunique()==21
    for line in manifest.itertuples():
        f=folder/'raw'/line.file
        h=hashlib.sha256()
        with open(f,'rb') as src:
            for b in iter(lambda:src.read(4194304),b''):h.update(b)
        assert f.stat().st_size==line.bytes and h.hexdigest()==line.sha256
        records.append([line.file,line.url,line.bytes,h.hexdigest()])
    pd.DataFrame(records,columns=['file','url','bytes','sha256']).to_csv(out/'archives.csv',index=False)
    print(m,'archive checks passed',flush=True)
    f=folder/'raw'/('AIS_2023_'+m+'_17.zip')
    a=np.zeros((8,2,1440*256),dtype=np.int64)
    quality=np.zeros((8,4),dtype=np.int64)
    with zipfile.ZipFile(f) as z:
        with z.open(next(n for n in z.namelist() if n.endswith('.csv'))) as src:
            for c in pd.read_csv(src,chunksize=500000,usecols=['LAT','LON','SOG','BaseDateTime']):
                for r,(_,lo,hi,left,right) in enumerate(regions):
                    v=c.loc[c.LAT.between(lo,hi,inclusive='left') & c.LON.between(left,right,inclusive='left')].dropna(subset=['BaseDateTime'])
                    if v.empty:continue
                    t=pd.to_datetime(v.BaseDateTime,utc=True)
                    quality[r]+=[len(v),v.SOG.isna().sum(),(v.SOG<0).sum(),(t.dt.date!=pd.Timestamp('2023-'+m+'-17').date()).sum()]
                    b=((v.LAT-lo)/(hi-lo)*16).astype(int).clip(upper=15)*16+((v.LON-left)/(right-left)*16).astype(int).clip(upper=15)
                    pos=(60*t.dt.hour.astype(int)+t.dt.minute)*256+b
                    for j,values in enumerate([pos,pos[v.SOG>=1]]):a[r,j]+=np.bincount(values,minlength=1440*256)
    for r in range(8):
        with np.load(folder/f'data/r{r}_d17.npz') as v:
            for j,s in enumerate(['gets','puts']):assert np.array_equal(v[s].ravel(),a[r,j])
        checks.append([m,r,*quality[r],a[r,1].sum()])
    pd.DataFrame(checks,columns='month region reports missing_speed negative_speed other_date moving'.split()).to_csv(out/'rebuild.csv',index=False)
    print(m,quality.sum(0),flush=True)
