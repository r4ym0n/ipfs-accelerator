from collections import defaultdict
from pathlib import Path
import json,statistics
def phase(h,t):
    if not h:return '未匹配'
    if h['at']>=t:return '提示晚到或同时'
    if h.get('done',float('inf'))<t:return '原图已读完'
    if h.get('meta_ready',float('inf'))<t:return '已取得图片地址'
    return '已收到提示，尚无图片地址'
def build(paths,window,fmt):
    groups=defaultdict(list)
    lead=[]
    for p in paths:
        hints={(r['token'],r['meta']):r for r in map(json.loads,(p/'events.jsonl').open()) if r['kind']=='hint'}
        for row in window(p):
            e=row['event']
            if not e['meta']:continue
            h=hints.get((e['token'],e['meta']))
            if h:lead.append(1000*(e['t0']-h['at']))
            groups[phase(h,e['t0'])].append(row)
    parts=['<h2>链上事件到达时，预取进行到了哪一步？</h2>']
    if lead:parts.append(f'<p>共匹配 {len(lead)} 个 IPFS 事件，其中 {sum(l>0 for l in lead)} 个提示先到。提示领先中位数为 {statistics.median(lead):.1f} ms。</p>')
    parts.append('<section><table><tr><th>阶段</th><th>事件数</th><th>对照低于 200 ms</th><th>预取低于 200 ms</th><th>对照 P50</th><th>预取 P50</th></tr>')
    from accept import report
    for k,v in groups.items():
        s=report(v)
        parts.append(f"<tr><td>{k}</td><td>{len(v)}</td><td>{s['base']['lt200']}</td><td>{s['race']['lt200']}</td><td>{fmt(s['base']['p50'])}</td><td>{fmt(s['race']['p50'])}</td></tr>")
    return ''.join(parts)+'</table></section><small>仅统计有 IPFS 根的事件。尚未读完的任务包含等待或失败，不能据此判断实际复用了多少字节。</small>'
