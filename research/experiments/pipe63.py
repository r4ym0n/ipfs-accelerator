import contextlib,json,os,subprocess,sys,tempfile
from pathlib import Path
from live_compare import ROOT,nodes
from research_metrics import folder,read

def main():
    os.umask(0o077)
    os.environ.update(RELAY_LAB_NATIVE='1',LAB_ROOT_HEADER='1',LAB_P0='1')
    d=Path(tempfile.mkdtemp(prefix='pipe63-',dir=ROOT/'runs'))
    print(d,flush=True)
    rows=[x for x in read(folder(52)) if x.get('ok')]
    good=rows[0]
    bad=next(r for r in rows if r['image']!=good['image'])
    with contextlib.ExitStack() as stack,(d/'events.jsonl').open('x') as f:
        def log(**row):print(json.dumps(row),file=f,flush=True)
        gw=nodes(stack,d,log,['demand'])['demand'][0].ipfs_gateway
        cmd=[sys.executable,str(ROOT/'services/fetchd/src/race_pipe.py'),'--gateway',gw,'--state',str(d/'race.sqlite')]
        for stage in ['metadata','index']:
            inputs=[dict(meta=good['meta'],image=bad['image'])] if stage=='metadata' else [dict(meta=good['meta'])]
            result=subprocess.run(cmd,input=json.dumps(inputs[0])+'\n',text=True,capture_output=True,timeout=25,check=True)
            row=json.loads(result.stdout)
            log(**row)
            assert (row['path'],row['image'],row['sha256'])==(stage,good['image'],good['logo_sha'])
        log(kind='end')
if __name__=='__main__':main()
