"""Standalone reader timeline with only timing, public roots and mint."""
import json,sys,html,statistics
from pathlib import Path
def render(source,out):
    a=list(map(json.loads,(Path(source)/'events.jsonl').open()))
    assert a[-1]['kind']=='end'
    results={(x['token'],x['arm']):x for x in a if x['kind']=='user'}
    chain=[r for r in a if r['kind']=='chain']
    data=[(r['token'],results[r['token'],'control'],results[r['token'],'warm']) for r in chain if r['meta']]
    both=[b['logo_end']-a['logo_end'] for _,a,b in data if a['ok'] and b['ok']]
    assert both and not any(x['logo_sha']!=y['logo_sha'] or x['image']!=y['image'] for _,x,y in data if x['ok'] and y['ok'])
    page=['''<!doctype html><html lang=zh-CN><meta charset=utf-8><meta name=viewport content="width=device-width, initial-scale=1">
<title>香港单机 · R70 首访对照</title><style>
body{margin:0 auto;padding:26px 4%;max-width:1060px;background:#f4f7f8;font:15px/1.55 system-ui;color:#15374a}
header{border-radius:16px;background:#103242;color:white;padding:20px 24px}h1{font-size:clamp(21px,3vw,30px);margin:3px 0 12px}small{color:#89ebd0}table{background:white;width:100%;border-collapse:collapse;border-radius:10px;overflow:hidden}th,td{padding:10px 6px;text-align:center;border-bottom:1px solid #dae5e8}th{color:#406477}button{border:1px solid #b5cccf;border-radius:8px;padding:9px 13px;background:white;cursor:pointer;margin:5px 3px}button.on{background:#103242;color:white}
section{margin-top:10px}article{display:grid;grid-template-columns:18% 58% 24%;align-items:center;padding:12px 8px;background:white;border-bottom:1px solid #d5e2e7}i{height:8px;display:block;background:#7791a4;margin:4px 0;border-radius:4px}i+i{background:#079373}b{font-size:13px}aside{text-align:right;font-size:13px}details{grid-column:1/-1;overflow-wrap:anywhere;font-size:12px;color:#52717e}summary{cursor:pointer}p{margin:12px 0}code{font-size:12px}
@media(max-width:640px){body{padding:12px 2%;font-size:12px}article{grid-template-columns:22% 50% 28%}aside,b{font-size:11px}td,th{padding:7px 2px}}
</style><header><small>IPFS ACCELERATOR　/　R70　/　香港</small><h1>最新代币的原图，预热后能快多少？</h1>''']
    page.append(f"独立链上通知 {len(chain)} 个　·　有效根事件 {len(data)} 个　·　共同成功 {len(both)} 对　·　预热更快 {sum(v<0 for v in both)} 对<br>配对中位差 {statistics.median(both):+.0f} ms（预热减按需）</header>")
    page.append('<p>2026-12-20 · 150 秒实时窗口。两端均启用按需直连，只有绿色组提前订阅和取图。以链上通知为起点，计入解析和完整图片读取。</p><table><tr><th>组别</th><th>500 ms</th><th>1 秒</th><th>3 秒</th><th>10 秒</th><th>成功中位</th></tr>')
    for i,name in [(1,'按需'),(2,'预热')]:
        v=[p[i]['logo_end'] for p in data if p[i]['ok']]
        page.append('<tr><td>'+name+'</td>'+''.join(f'<td>{sum(x<=n for x in v)}</td>' for n in (500,1000,3000,10000))+f'<td>{statistics.median(v):.0f} ms</td></tr>')
    page.append('</table><p>上方灰蓝为按需，下方绿色为预热。条长按 3 秒封顶，右侧为实际毫秒数，× 为未按时成功。只比较同一事件，点击详情核对。</p><button class="on" onclick="show(this,0)">全部</button><button onclick="show(this,1)">预热更快</button><button onclick="show(this,2)">预热更慢</button><button onclick="show(this,3)">图片在途合并</button><section>')
    for i,(token,x,y) in enumerate(data,1):
        ts=[r['logo_end'] if r['ok'] else None for r in (x,y)]
        label=0 if None in ts else (1 if ts[1]<ts[0] else 2 if ts[1]>ts[0] else 0)
        mode=y.get('logo_flight') or '-'
        page.append(f'<article data-k="{label}" data-j="{int(mode.startswith("join_"))}"><b>{i:02} · {html.escape(token[:5])}</b><div>')
        for t in ts:page.append(f'<i style="width:{min(100,(t or 0)/30):.2f}%"></i>')
        page.append('</div><aside>'+' / '.join('×' if t is None else str(round(t)) for t in ts)+'</aside>')
        page.append('<details><summary>详情 · '+html.escape(mode)+'</summary>mint　'+html.escape(token)+'<br>图片根　'+html.escape(x.get('image') or y.get('image') or '-')+'</details></article>')
    page.append('''</section><p>单次窗口，节点启动状态可能不同。收益不能外推到其他平台或时段。</p><script>function show(btn,n){for(let b of document.querySelectorAll('button'))b.classList.toggle('on',b===btn);for(let r of document.querySelectorAll('article'))r.style.display=n===0||(n===3?r.dataset.j==='1':+r.dataset.k===n)?'grid':'none'}</script></html>''')
    Path(out).write_text(''.join(page))
if __name__=='__main__':render(*sys.argv[1:])
