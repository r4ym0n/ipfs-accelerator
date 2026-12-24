import json,csv,sys,collections
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'r125'))
from join import mh
d=Path('docs/results')
def records(name):
    with (d/name).open() as f:return list(csv.DictReader(f))
h=['''<!doctype html><html lang="zh"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>香港 · IPNI 广告筛选实验</title><style>body{max-width:1040px;margin:24px auto;padding:0 14px;color:#192e46;font:16px/1.6 system-ui;background:#f5f8fa}h2{margin-top:1.5em}section{overflow:auto}table{width:100%;border-collapse:collapse;background:white;white-space:nowrap}th,td{text-align:right;padding:8px;border-bottom:1px solid #dfebf2}th{background:#133b57;color:white}td:first-child,th:first-child{text-align:left}small{color:#526c81}.bar{height:16px;background:#0a8279}b{color:#086658}article{background:white;padding:15px;border-left:4px solid #058977}</style>
<small>香港 · 2026-12-21 · R127–R131</small>
<h1>从广告哈希到完整原图</h1>''']
users=records('r131.csv')
live=list(map(json.loads,Path('runs/r131/live.jsonl').read_text().splitlines()))
a=[r for r in live if 'mh' in r]
counts=[len(a),sum(bool(r.get('verified')) for r in a),sum(bool(r.get('image')) for r in a),sum(bool(r.get('done')) for r in a)]
hits=sum(x['confirmed']=='True' for x in users)
early=sum(x['ready_before_user']=='True' for x in users)
h.append(f'<article>在独立的第三个窗口中，检查 <b>{counts[0]}</b> 个候选，读完 <b>{counts[-1]}</b> 张图片。关联到同窗用户事件 {hits} 次，其中 <b>{early}</b> 次在请求之前就绪。窗口内共有 {len(users)} 个 IPFS metadata 事件。</article>')
h.append('<h2>实时筛选</h2>')
for title,n in zip(['检查候选','完整哈希验证','提取图片 CID','读完图片'],counts):
    h.append(f'<div style="display:grid;align-items:center;grid-template-columns:130px auto 48px;gap:8px"><span>{title}</span><div class="bar" style="width:{100*n/max(1,len(a))}%"></div>{n}</div>')
h.append('<p>每页前 10 条随机抽取至多 2 条，每个候选最多读 4 KiB。只让校验通过、具有 name、symbol 和 image 字段且指向 IPFS 根的 JSON 触发原图读取。</p><h2>位置过滤能保留多少提前信号？</h2><section><table><tr><th>窗口</th><th>规则</th><th>候选数</th><th>保留量</th><th>匹配 metadata</th><th>提前 metadata</th><th>提前原图</th></tr>')
for source,fn in [(124,'r125.csv'),(128,'r128.csv'),(131,'r131-roots.csv')]:
    pages=[x for x in map(json.loads,Path(f'runs/r{source}/ads.jsonl').read_text().splitlines()) if x['kind']=='page']
    pos={}
    for p in pages:
        for i,k in enumerate(p['mh']):pos.setdefault(k,i)
    first={}
    for row in records(fn):first.setdefault((row['role'],mh(row['cid'])),row)
    for cut in [None,40,10]:
        keys={k for k,v in pos.items() if cut is None or v<cut}
        vals=[r for (role,k),r in first.items() if k in keys]
        earlyrows=[r for r in vals if float(r['vs_pump'] or 0)>0]
        label='全部' if not cut else '前 '+str(cut)
        h.append(f"""<tr><td>R{source}</td><td>{label}</td><td>{len(keys)}</td><td>{len(keys)/len(pos):.1%}</td><td>{sum(r['role']=='meta' for r in vals)}</td><td>{sum(r['role']=='meta' for r in earlyrows)}</td><td>{sum(r['role']=='image' for r in earlyrows)}</td></tr>""")
h.append('''</table></section><p>表格按各窗内首次见到的不同根去重。提前表示本地收到条目早于 PumpDev。这里是假定检查所有入选哈希的事后统计，实际抽样数量见上方。</p>
<h2>识别能力与真实覆盖</h2><p>历史正样本中，16 个已知 metadata 全部提取正确图片 CID。另一次实时盲抽的 66 个候选中没有可用图片链接。不能把历史识别率当作实时命中率。</p><small>实验仓与用户网关隔离，未用广告结果向用户提供服务。</small></html>''')
(d/'r131.html').write_text(''.join(h))
from datetime import datetime,timezone,timedelta
follow=json.loads(Path('runs/r132/final.json').read_text())['matched'][0]
tx=json.loads(Path('runs/r132/chaincheck.json').read_text())
assert follow['mint']==tx['mint'] and follow['meta']==tx['meta'] and follow['match_bytes'] and follow['match_image']
item=next(x for x in a if x.get('mh')==mh(follow['meta']))
assert item['done']<tx['blockTime']<follow['feed']
s=['<h2>用户窗口结束后的交叉核验</h2><article>有 1 张原图在创建交易的区块时间前约 <b>116 秒</b>、PumpDev 提示前 <b>117.35 秒</b> 读完。复查确认 78,549 字节原图摘要与 CID 一致。区块时间为秒级估计。此案例未计入同窗用户指标。</article>','<section><table><tr><th>香港时间</th><th>观测</th></tr>']
for t,title in [(item['t'],'开始检查哈希'),(item['classified'],'验证 249 字节并提取图片 CID'),(item['done'],'读完原图'),(tx['blockTime'],'交易区块时间'),(follow['feed'],'PumpDev 提示')]:
    tm=datetime.fromtimestamp(t,timezone(timedelta(hours=8))).strftime('%H:%M:%S.%f')[:-3]
    s.append(f'<tr><td>{tm}</td><td>{title}</td></tr>')
s.append(f"""</table></section><p><a href="https://solscan.io/tx/{tx['sig']}">核对创建交易 · slot {tx['slot']}</a></p><p style="overflow-wrap:anywhere">Mint　{tx['mint']}<br>Metadata　{tx['meta']}<br>Image　{item['image']}</p>""")
(d/'r131.html').write_text(''.join(h).replace('<h2>位置过滤',''.join(s)+'<h2>位置过滤').replace('R127–R131','R127–R132'))
