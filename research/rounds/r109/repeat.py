"""Verify the combined variant in idle gaps of the existing monitor only."""
import time,json,os,sys,shutil,subprocess,tempfile
from pathlib import Path
from summary import summary
def eligible(status,age,n):
    return not status.get('conflicts') and 45<=age<85 and n<6
def run(parent):
    os.umask(0o077)
    root=Path.cwd()
    dest=Path(tempfile.mkdtemp(prefix='repeat-',dir=root))
    print(dest,flush=True)
    for a in ['pool','base']:(dest/a).symlink_to(root/a)
    done=set()
    for _ in range(220):
        if (root/'STOP').exists() or shutil.disk_usage(root).free<10*(1<<30) or len(done)>=6:break
        log=parent/'windows.jsonl'
        rows=[json.loads(x) for x in log.read_text().splitlines() if x.endswith('}')]
        age=time.time()-log.stat().st_mtime
        if rows and rows[-1]['index'] not in done and eligible(rows[-1]['scores'],age,len(done)):
            idx=rows[-1]['index']
            mode=['std','rev'][len(done)%2]
            done.add(idx)
            before=set(dest.glob(mode+'-*'))
            subprocess.run([sys.executable,'-B',str(root/'run.py'),'68',mode],cwd=dest,check=True,timeout=140)
            d,=set(dest.glob(mode+'-*'))-before
            s=summary([d])
            peers=[r['peers'] for r in map(json.loads,(d/'events.jsonl').read_text().splitlines()) if r['kind']=='node']
            valid=len(peers)==2 and min(peers)>0 and not s['conflicts']
            with (dest/'windows.jsonl').open('a') as f:print(json.dumps(dict(after=idx,window=d.name,peers=peers,valid=valid,stats=s)),file=f)
            with (dest/'REPORT.md').open('a') as f:
                print('\n##',d.name,'启动邻居',peers,'有效窗口',valid,file=f)
                for key in ['base','race']:
                    a=s[key];print('-',key,'总数',a[0],'200 ms 完成',a[1],'10 秒完成',a[5],'P50/P95 ms',a[6:],file=f)
            blocked=any(r.get('code') in (401,403,429) for r in map(json.loads,(d/'pool/demand/peer.jsonl').read_text().splitlines()))
            if blocked or s['conflicts'] or not valid:break
        time.sleep(10)
if __name__=='__main__':run(Path(sys.argv[1]))
