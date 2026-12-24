import json,sys,subprocess,re,os
from pathlib import Path
def collect(window,out,limit=16):
    seen=set();jobs={}
    for x in map(json.loads,(window/'events.jsonl').read_text().splitlines()):
        if x.get('ok') and x['meta'] not in seen and x['image'] not in seen:
            jobs[x['meta']]='meta';jobs[x['image']]='image'
            seen.update(jobs)
            if len(jobs)>=limit*2:break
    assert jobs and all(re.fullmatch('[A-Za-z0-9]{40,100}',k) for k in jobs)
    out.mkdir()
    (out/'roots.json').write_text(json.dumps(jobs))
    with (out/'dht.txt').open('x') as f:
        subprocess.run(['sh','-c','LAB_RSA="$(openssl genrsa -traditional 2048 2>/dev/null)" || exit 1;export LAB_RSA;exec "$@"','lab','runs/r100/probe','dht',*jobs],stdout=f,timeout=75,check=True)
if __name__=='__main__':
    os.umask(0o077)
    collect(Path(sys.argv[1]),Path(sys.argv[2]))
