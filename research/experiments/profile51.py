import time,tempfile,os,contextlib,json,sys
from pathlib import Path
from live_compare import ROOT,nodes
from ws_user import user
def main():
    os.umask(0o077)
    os.environ.update(RELAY_LAB_NATIVE='1',LAB_ROOT_HEADER='1',LAB_P0='1')
    events={}
    for f in sorted((ROOT/'runs').glob('*/events.jsonl')):
        if f.parent.name.startswith('cohort52-'):continue
        for line in f.open():
            try:x=json.loads(line)
            except ValueError:continue
            if x.get('kind') in ('chain','request') and x.get('slot') and x.get('tx') and x.get('meta'):
                events.setdefault(x['meta'],x)
    chosen=sorted(events.values(),key=lambda r:r['t0'])[-80:]
    d=Path(tempfile.mkdtemp(prefix='profile51-',dir=ROOT/'runs'))
    print(d,flush=True)
    with (d/'events.jsonl').open('x') as f,contextlib.ExitStack() as stack:
        def log(**r):print(json.dumps(dict(at=time.time(),**r)),file=f,flush=True)
        arm=nodes(stack,d,log,['demand'],trace51=True)['demand'][0]
        for e in chosen:
            user('profile',arm.ipfs_gateway,dict(e,t0=time.time()),log,detail=True)
            time.sleep(.12)
        time.sleep(6)
        log(kind='end',n=len(chosen))
if __name__=='__main__':main()
