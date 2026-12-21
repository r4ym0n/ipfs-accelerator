"""Offline comparison of full response deadlines and individual paired requests."""
from html import escape
import json
import sys
from ab_metrics import ok
from stats import dist

STYLE = """
body{background:#f5f7fb;color:#182b42;font:16px/1.6 system-ui,sans-serif;max-width:940px;margin:4vh auto;padding:0 16px}
section{background:white;padding:1em 1.5em;border-radius:14px;margin:20px 0}
h1,h2,h3{margin:.6em 0}p{color:#47596d}b{font-variant-numeric:tabular-nums}
.row{display:grid;grid-template-columns:6em 1fr 7em;align-items:center;gap:9px}
.track{background:#edf1f5;border-radius:5px}.bar{height:14px;border-radius:5px}
summary{cursor:pointer;color:#18548e;padding:12px 0}
table{width:100%;font-size:.9em;text-align:right;border-collapse:collapse}
td,th{border-bottom:1px solid #e6ebf0;padding:6px}
td:first-child{text-align:left;overflow-wrap:anywhere;max-width:13em;font:12px monospace}
details{overflow:auto}
"""


def render(rows, delay):
    group = [r for r in rows if r['delay']==delay]
    if not group:
        return
    print(f'<section><h3>识别图片 CID 后 {delay} ms 访问 · {len(group)} 对</h3>')
    for arm, label, color in [('plain','普通节点','#576f9c'),('side','接入旁路','#008576')]:
        times = [r[arm]['ms'] for r in group if ok(r,arm)]
        d = dist(times)
        stat = f'P50 {d[1]} ms　P95 {d[2]} ms' if d else '无成功样本'
        print(f'<p><b style="color:{color}">{label}</b>　{stat}</p>')
        for cut in (500,1000,3000,10000):
            n = sum(t<=cut for t in times)
            pct = n*100/len(group)
            print(f'<div class="row"><span>≤ {cut/1000:g} s</span><div class="track">'
                  f'<div class="bar" style="background:{color};width:{pct}%"></div>'
                  f'</div><b>{n}/{len(group)} · {pct:.0f}%</b></div>')
    print('<details><summary>逐图核对加载时间与旁路路径</summary><table><tr>'
          '<th>图片 CID</th><th>普通 ms</th><th>旁路 ms</th><th>旁路根命中</th><th>取图路径</th></tr>')
    for r in sorted(group,key=lambda x:x['known']):
        print('<tr><td>'+escape(r['cid'])+'</td>')
        for arm in ('plain','side'):
            t = f"{r[arm]['ms']:.2f}" if ok(r,arm) else '未完成'
            print(f'<td>{t}</td>')
        hot = '是' if r.get('side',{}).get('hot') else '否'
        print(f'<td>{hot}</td><td>'+escape(r.get('route') or '无')+'</td></tr>')
    print('</table></details></section>')


if __name__=='__main__':
    print('<!doctype html><html lang="zh-CN"><meta charset="utf-8">'
          '<meta name="viewport" content="width=device-width,initial-scale=1">'
          '<title>Kubo 图片首访对照</title><style>'+STYLE+'</style>'
          '<h1>旁路能让多少张新图按时返回？</h1>'
          '<p>2026-12-18 · 同机双 Kubo v0.43.2 · 每张图同时访问两台节点。'
          '条形代表从发出 GET 到完整收到图片的累计成功率，失败保留在分母。'
          '分位数只计成功。未计元数据解析、浏览器渲染和跨区传输。</p>')
    for name in sys.argv[1:]:
        with open(name) as stream:
            events = list(map(json.loads,stream))
        if events[-1]['kind']!='end':
            raise ValueError('incomplete run')
        mode = {'external':'独立 Go 进程 · Unix socket · LevelDB','import':'标准 dag/import 处理器','put':'标准 block/put 处理器'}.get(
            events[0].get('mode'),'BlockService 直接写入')
        print(f'<h2>{mode}</h2>')
        for delay in (50,1000):
            render([r for r in events if r['kind']=='trial' and 'delay' in r],delay)
    print('</html>')
