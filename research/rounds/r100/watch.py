from discover import *
from rank import load
import time,shutil
def main(parent):
    os.umask(0o077)
    last=0
    for _ in range(520):
        if Path('STOP').exists() or shutil.disk_usage('.').free<10*(1<<30):break
        records=[json.loads(l) for l in (parent/'windows.jsonl').read_text().splitlines() if l.endswith('}')]
        if records and records[-1]['index']>last:
            record=records[-1];last=record['index']
            name=record['window']
            assert re.fullmatch('(rev|std)-[a-z0-9_]+',name)
            window=parent/name
            out=Path('runs/r100')/name
            if not out.exists() and not record['scores']['conflicts']:
                collect(window,out,8)
                kinds,h,addrs=load(out)
                top=sorted(((len(group),p) for p,group in h.items() if addrs[p] and re.fullmatch('[1-9A-HJ-NP-Za-km-z]{40,65}',p)),reverse=True)
                with Path('runs/r100/REPORT.md').open('a') as f:
                    print('\n##',name,file=f)
                    print(len(kinds),'个根，返回记录的根数',len(set().union(*h.values())),'，不同 Peer',len(h),file=f)
                    for count,p in top[:6]:print('-',p,count,file=f)
        time.sleep(15)
if __name__=='__main__':main(Path(sys.argv[1]))
