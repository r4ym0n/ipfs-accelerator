"""Eight independent samples at 15-minute intervals. Never modify the resident service."""
import os,sys,subprocess,time,shutil,datetime,json
from pathlib import Path
from summarize import snapshot,read
root=Path.cwd()
def report(label):
    data=snapshot(root)
    with (root/'REPORT.md').open('a') as f:
        print('\n##',datetime.datetime.now(datetime.timezone.utc).isoformat(),label,file=f)
        print('\n累计按首次哈希去重，按常驻库首次 PumpDev 提示核对。只测候选，不计算用户 P50。\n',file=f)
        for group,g in data['groups'].items():
            print('-',group,'检查',g['tested'],'链接',g['linked'],'完整图片',g['done'],'匹配',g.get('matched',0),'提前',g.get('early',0),file=f)
    print(label,len(data['windows']),flush=True)
def stop():
    return (root/'STOP').exists() or shutil.disk_usage(root).free<10*(1<<30)
def pause(until):
    while not stop() and time.monotonic()<until:time.sleep(min(5,max(0,until-time.monotonic())))
def run(n):
    d=root/f'w{n:02}'
    d.mkdir(mode=0o700)
    (d/'pool').symlink_to('/opt/lab119/pool')
    with (d/'ads.jsonl').open('x') as ad,(d/'live.jsonl').open('x') as live:
        py=[sys.executable,'-B']
        w=subprocess.Popen(py+['/opt/lab128/watch.py','250'],cwd=d,stdout=ad)
        p=None
        try:
            p=subprocess.Popen(py+[str(root/'live.py'),str(n)],cwd=d,stdout=live)
            started=time.monotonic()
            tick=started+55
            while w.poll() is None or p.poll() is None:
                if stop() or time.monotonic()-started>330: return False
                if w.poll() not in (0,None) or p.poll() not in (0,None):return False
                if time.monotonic()>=tick:
                    report('采集中')
                    tick+=60
                time.sleep(3)
        finally:
            for child in [p,w]:
                if child is not None and child.poll() is None:
                    child.terminate()
                    try:child.wait(18)
                    except subprocess.TimeoutExpired:child.kill();child.wait()
    a=read(d/'ads.jsonl');b=read(d/'live.jsonl')
    peer=d/'shadow/demand/peer.jsonl'
    if peer.exists() and any(r.get('code') in (401,403,429) for r in read(peer)):return False
    return bool(a and b and a[-1].get('kind')=='end' and not a[-1]['stopped'] and 'end' in b[-1] and not b[-1]['halted'])
def main():
    os.umask(0o077)
    start=time.monotonic()
    for n in range(1,9):
        if stop() or not run(n):
            report('提前停止')
            return 1
        report('窗口完成')
        pause(start+900*n)
        report('延迟复查')
        if stop():return 1
    report('采样结束')
    return 0
if __name__=='__main__':sys.exit(main())
