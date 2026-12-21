"""Self contained view of completed independent subscription runs."""
import html,json,sys,collections,statistics

def render(path):
    with open(path) as f: rows=list(map(json.loads,f))
    assert any(r['kind']=='end' for r in rows)
    req=[x for x in rows if x['kind']=='request']
    arms=['cold','base','merged']
    users={(x['token'],x['arm']):x for x in rows if x['kind']=='user'}
    assert len(users)==3*len(req)
    source=collections.defaultdict(list)
    for r in rows:
        if r['kind']=='signal' and r['meta']:source[(r['token'],r['meta'])].append(r['t0'])
    print('<section><h2>'+html.escape(path.split('/')[-2])+f' · {len(req)} 条链上请求</h2>')
    print('<table><tr><th>策略</th><th>500 ms</th><th>1 秒</th><th>3 秒</th><th>10 秒</th></tr>')
    for arm,label in zip(arms,['无预热','原 fetchd 路径','fetchd + Go']):
        times=[u['logo_end'] for (_,k),u in users.items() if k==arm and u['ok']]
        print('<tr><th>'+label+'</th>')
        for ms in [500,1000,3000,10000]:
            n=sum(t<=ms for t in times)
            print(f'<td><meter max="{len(req)}" value="{n}"></meter> {n}/{len(req)}</td>')
        print('</tr>')
    print('</table><p>预热信号领先为正，落后为负。只匹配相同 mint 和 metadata CID。表中所有耗时单位为毫秒。</p>')
    print('<table><tr><th>Mint 前缀</th><th>信号领先</th><th>无预热</th><th>原路径</th><th>合并版</th><th>合并版分段耗时</th></tr>')
    for r in req:
        token=r['token']
        t=source[(token,r['meta'])]
        delta=round(1000*(r['t0']-min(t))) if t else '—'
        print('<tr><td title="'+html.escape(token)+'">'+html.escape(token[:10])+f'</td><td>{delta}</td>')
        for arm in arms:
            row=users[token,arm]
            if row['ok']:v=str(round(row['logo_end']))
            else:v={'unsupported_meta':'无可用根','TimeoutError':'超时','unsupported_image':'非根图片'}.get(row.get('error'),'失败')
            print('<td>'+v+'</td>')
        if row['ok']:
            a=row['metadata_end']/100
            b=(row['logo_end']-row['metadata_end'])/100
            print(f'<td><div class="time" title="元数据 {a*100:.1f}，解析与图片 {b*100:.1f}"><i style="width:{a}%"></i><b style="width:{b}%"></b></div></td>')
        else:print('<td>—</td>')
        print('</tr>')
    print('</table></section>')

if __name__=='__main__':
    print('''<!doctype html><html lang="zh-CN"><meta charset="utf-8"><title>独立用户 WS 实测</title>
    <style>body{max-width:1040px;margin:3em auto;padding:0 16px;font:15px/1.6 system-ui;color:#163147;background:#f4f7fa}
    section{background:white;padding:1.4em;margin:1em auto;border-radius:12px;overflow-x:auto}table{width:100%;border-collapse:collapse}
    th,td{padding:6px;border-bottom:1px solid #dde5ea;text-align:right;font-variant-numeric:tabular-nums}
    td:first-child,th:first-child{text-align:left}meter{width:5em}.time{display:flex;background:#e9edf2;height:12px;min-width:160px}
    i{background:#3867bf}b{background:#08987a}</style>
    <h1>从链上 WebSocket 到完整图片</h1>
    <p>三组收到同一事件后分别读取元数据、解析图片 CID、下载并验证图片。总预算 10 秒。不可解析和超时都保留在分母。</p>
    <p>分段图横轴为 0 至 10 秒，蓝色为元数据阶段，绿色为解析和图片下载。悬停查看数值。复测轮交换启动顺序，并对 HTTP 429 增加 60 秒冷却。两轮分别展示。</p>''')
    for name in sys.argv[1:]:render(name)
    print('</html>')
