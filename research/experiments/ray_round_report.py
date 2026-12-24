"""Create a VM round note from completed paired runs only."""
from image_metrics import dist
from live_compare import ROOT
from pathlib import Path
import collections,sys,datetime,json
def load(n):
    d=Path((ROOT/f'runs/logs/ray{n}.log').read_text().splitlines()[0])
    r=list(map(json.loads,(d/'events.jsonl').open()))
    assert r[-1]['kind']=='end'
    pairs=[x for x in r if x['kind']=='pair']
    u={(x['arm'],x['token']):x for x in r if x['kind']=='user'}
    h={x['token']:x for x in r if x['kind']=='hint'}
    assert len(pairs)==len(h)==r[-1]['n']==len(u)//2
    return d,r,pairs,h,u
def report(n):
    d,r,pairs,h,u=load(n)
    t=datetime.datetime.fromtimestamp(r[0]['at'],datetime.timezone.utc)
    arms=[{},{ }]
    for p in pairs:
        m=p['token']
        for k in ('base','merged'):
            arms[int(k==p['warm'])][m]=u[k,m]
    a,b=arms
    assert len(a)==len(b)==len(pairs)
    both=[m for m in a if a[m]['ok'] and b[m]['ok']]
    ds=[b[m]['logo_end']-a[m]['logo_end'] for m in both]
    mismatch=sum(any(a[m][k]!=b[m][k] for k in ('metadata_sha','image','logo_sha')) for m in both)
    valid={x['token'] for x in u.values() if x.get('image')}
    wrong={x['token'] for x in u.values() if x.get('image') and x['image']!=x['token']}
    cmd='research/experiments/ray_demand.py'+(' --queue' if n>=48 else '')+(' --reverse' if n in (47,50) else '')
    mode='按浏览器请求顺序排队，同时最多放行 3 对，每对两侧均完成后释放名额。等候计入 10 秒，等待超出 9.5 秒跳过预热。' if n>=48 else '所有到达的对照请求立即派发，不等候预热。'
    peers=[x['peers'] for x in r if x['kind']=='node']
    waits=[x['metadata_start'] for x in u.values() if 'metadata_start' in x]
    o=[f'# R{n} · Raydium 页面实时触发的双根读取',f'{t:%Y-%m-%d %H:%M UTC}，VM 211 临时 Firefox，两个独立仓库、相同加速器，启动邻居 {peers}。{mode}两个节点交替承担并行组。最多 2 个图片预热同时运行，未获名额仍照常计入并行策略分母。',
    f'    .venv/bin/python {cmd}\n    python3 research/experiments/image_metrics.py runs/{d.name}',
    f'采集记录 runs/{d.name}，启动日志 runs/logs/ray{n}.log。先看到列表双根，再因页面真实图片请求触发。已观察 {r[-1]["known"]} 个候选图片根和 {r[-1]["images"]} 个不同请求根，触发时可唯一关联 metadata 的 {len(pairs)} 个纳入。T0 为浏览器请求回调，两个用户都从 metadata 开始，按需侧解析后下载图片，并行侧可同时启动图片下载。原始网页不会等待这两次实验读取。此处衡量节点双根加载，不是新币链上时延。',
    '| 组 | 0.5 / 1 / 3 / 10 秒成功 | 成功 P50 / P95 ms |\n|---|---|---|']
    for k,j in zip(('顺序','并行策略'),arms):
        times=[v['logo_end'] for v in j.values() if v['ok']]
        o[-1]+=f'\n| {k} | '+ ' / '.join(str(sum(t<=deadline for t in times)) for deadline in (500,1000,3000,10000))+' | '+' / '.join(map(str,dist(times)))+' |'
    c=collections.Counter(x['err'] or 'ok' for x in h.values())
    o.append(f'预热回执 {dict(c)}，budget 表示并发已满，late 表示已晚。用户发起 metadata 前等待 P50/P95 为 {dist(waits)} ms。配对成功 {len(ds)}，并行更快 {sum(x<0 for x in ds)}，并行减顺序的配对差值 P50/P95 为 {dist(ds)} ms，摘要冲突 {mismatch}。能解析到图片根 {len(valid)}，与候选不符 {len(wrong)}。')
    for label,j in zip(('顺序','并行'),arms):
        o.append(label+'失败分布 '+str(dict(collections.Counter(x['step']+'/'+x['error'] for x in j.values() if not x['ok']))))
    o.append('不同窗口受节点邻居、网关缓存、列表变更和网络状态影响，不能把跨轮差值归因于单项调度变化。')
    file=ROOT/f'docs/rounds/R{n}.md'
    if not file.exists():file.write_text('\n\n'.join(o)+'\n')
    print(n,d.name,o[4],o[5])
if __name__=='__main__':
    for n in sys.argv[1:]:report(int(n))
