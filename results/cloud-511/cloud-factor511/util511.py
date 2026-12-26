from pathlib import Path
import json,csv,hashlib,sys,statistics as st
R=Path(__file__).resolve().parent
P=R.parent/'cloud-net510'
def read(p):
 with p.open(newline='') as f:return list(csv.DictReader(f))
def write(p,rows):
 with p.open('w',newline='') as f:
  w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def js(p):return json.loads(p.read_text())
def save(p,v):p.write_text(json.dumps(v,indent=2))
def freeze(path,names):path.write_text(''.join(sha(R/k)+'  '+k+'\n' for k in names))
def check(path):
 for line in path.read_text().splitlines():
  h,f=line.split();assert sha(R/f)==h,f
def relief(s):return s-max(s-6,(32-s)//2+6)
def features(x):return [int(x['mib']),int(x['load']),relief(int(x['load']))]
def analytic(x):return 6*.317509*features(x)[2]-{0:.8534465,1:9.039273,4:34.120012}[int(x['mib'])]
