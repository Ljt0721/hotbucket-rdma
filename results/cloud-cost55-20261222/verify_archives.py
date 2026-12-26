"""Validate the four raw archives. With --restore, recreate the local drill-down links."""
import csv, hashlib, json, sys, tarfile
from pathlib import Path
root = Path(__file__).resolve().parent
def require(ok, name):
    if not ok:
        raise ValueError(name)
cases = {x["label"]: x["case"] for x in json.loads((root/"protocol.json").read_text())["order"]}
require(len(cases)==154 and set(cases.values())=={"persistent","transient"}, "protocol")
with (root/"raw-files.csv").open(newline="") as f:
    remaining = {(a,b,c):(int(n),h) for a,b,c,n,h in list(csv.reader(f))[1:]}
require(len(remaining)==1386, "manifest")
for host in ("coord","a","b","c"):
    with tarfile.open(root/(host+".tgz")) as t:
        for obj in t:
            if obj.isdir():
                continue
            label, name = Path(obj.name).parts
            key = host,label,name
            require(obj.isfile() and key in remaining, key)
            data = t.extractfile(obj).read()
            require(remaining.pop(key)==(len(data),hashlib.sha256(data).hexdigest()), key)
            if "--restore" in sys.argv:
                path = root/cases[label]/"runs"/label/name
                require(root in path.resolve().parents, path)
                path.parent.mkdir(parents=True,exist_ok=True)
                if path.exists():
                    require(path.read_bytes()==data, path)
                else:
                    with path.open("xb") as f:
                        f.write(data)
require(not remaining, "missing files")
print("Verified 1386 raw files across 154 runs.")
