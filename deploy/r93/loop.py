"""Bounded, serial live verification on the isolated HK host."""
from pathlib import Path
import os,sys,time,json,shutil,subprocess,tempfile
from summary import summary
ROOT=Path(__file__).resolve().parent
def qualifies(s):
    a=s['pool'];b=s['base'];u=s['first_meta']['pool']
    return (not s['conflicts'] and a[0]>=30 and a[5]>=b[5] and a[5]>=.95*a[0]
            and len(a)==8 and a[6]<200 and len(u)==8 and u[6]<200 and a[1]>.5*a[0])
def run():
    os.umask(0o077)
    root=Path(tempfile.mkdtemp(prefix='monitor-',dir=ROOT))
    print(root,flush=True)
    for name in ['acceleratord','checknode']:(root/name).symlink_to(ROOT/name)
    report=root/'REPORT.md'
    report.write_text('# 香港实时链路复核\n\n按需、选路、常驻分别统计原图读完 P50，单位 ms。缺失表示没有成功样本。分母保留不支持引用与超时。完整摘要见 windows.jsonl。\n')
    for i in range(24):
        if (ROOT/'STOP').exists() or shutil.disk_usage(root).free<10*(1<<30):break
        if sum(p.stat().st_size for p in root.rglob('*') if p.is_file() and not p.is_symlink())>2*(1<<30):break
        mode=['std','rev'][i%2]
        before=set(root.glob(mode+'-*'))
        t=time.time()
        subprocess.run([sys.executable,'-B',str(ROOT/'run3.py'),'90',mode],cwd=root,check=True,timeout=165)
        d,=set(root.glob(mode+'-*'))-before
        stats=summary([d])
        record=dict(index=i+1,window=d.name,started=t,qualified=qualifies(stats),scores=stats)
        with (root/'windows.jsonl').open('a') as f:print(json.dumps(record),file=f)
        with report.open('a') as f:
            print('\n## 窗口',i+1,d.name,file=f)
            for k in ['base','pool','warm']:
                v=stats[k]
                print('-',k,'成功',str(v[5])+'/'+str(v[0]),'P50',v[6] if len(v)>6 else '缺失','200 ms 内',v[1],file=f)
            print('摘要冲突',stats['conflicts'],'选路达标',record['qualified'],file=f)
        if stats['conflicts'] or i==23:break
        for _ in range(24):
            if (ROOT/'STOP').exists():return
            time.sleep(10)
if __name__=='__main__':run()
