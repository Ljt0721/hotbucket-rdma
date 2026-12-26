from pathlib import Path
import subprocess,time,csv,sys,json
r=Path(__file__).resolve().parent
f=r.parent/'cloud-payload56/main'
def ready():
 if not (f/'against-none.csv').exists():return False
 assert len(list(csv.DictReader((f/'summary.csv').open())))==9
 assert len(list(csv.DictReader((f/'runs.csv').open())))==315
 assert len(list(csv.DictReader((f/'raw-files.csv').open())))==2835
 assert len(list(f.glob('*-cleanup.log')))==3
 return True
for j in range(360):
 if ready():break
 time.sleep(10)
else:raise TimeoutError('Cost verification not complete')
for args in [['analyse.py','--plans'],['deploy.py'],['run.py','main'],['verify.py','main'],['analyse.py']]:
 print(args,flush=True)
 subprocess.run([sys.executable,'-B',*args],cwd=r,check=True)

