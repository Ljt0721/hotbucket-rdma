from method import *
import requests,zstandard as zstd,io,concurrent.futures as cf
d=R/'raw';d.mkdir(exist_ok=True)
def fetch(c):
 rate='8000' if c=='rnha' else '2000'
 url=f'https://cache-datasets.s3.amazonaws.com/cache_dataset_txt/2023_metaCDN/{c}0c01_20230315_20230322_0.{rate}.csv.zst'
 f=d/(c+'.zst')
 if not f.exists():
  x=requests.get(url,headers={'Range':'bytes=0-2097151'},stream=True,timeout=75)
  with x:
   print(c,x.status_code,x.headers.get('Content-Range'),flush=True)
   if x.status_code!=206:raise ValueError(x.status_code)
   b=x.content;assert len(b)==2097152;f.write_bytes(b)
   save(d/(c+'.json'),dict(url=url,etag=x.headers['ETag'],range=x.headers['Content-Range'],sha256=sha(f)))
 with f.open('rb') as a,zstd.ZstdDecompressor().stream_reader(a) as u:
  content=io.BufferedReader(u);v=[content.readline() for _ in range(16500)]
 (d/(c+'.csv')).write_bytes(b''.join(v))
 print(c,len([s for s in v if s]),v[0][:185],v[1][:185])
with cf.ThreadPoolExecutor(3) as pool:list(pool.map(fetch,['reag','rnha','rprn']))

