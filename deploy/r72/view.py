import json,sys
from pathlib import Path
arms=['native','control','connect','warm']
sets=[]
for file in sys.argv[1:]:
    rows=list(map(json.loads,Path(file).open()))
    assert rows[-1]['kind']=='end'
    by={r['token']:{} for r in rows if r['kind']=='chain' and r['meta']}
    for r in rows:
        if r['kind']=='user':
            by[r['token']][r['arm']]=[round(r['logo_end'],3) if r['ok'] else None,r.get('metadata_flight'),r.get('error')]
    sets.append(dict(peers=[rows[0][a] for a in arms],data=[[k,[v[a] for a in arms]] for k,v in by.items()]))
assert len(sets)==3
print("""<!doctype html><html lang="zh"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>香港新币图片首访 · R72</title>
<style>
body{margin:auto;padding:20px;max-width:970px;color:#142d3c;background:#f6f8fb;font:15px/1.6 system-ui}h1{font-size:clamp(22px,4vw,34px);margin:6px 0}
small{color:#4a6275}section{background:white;border-radius:14px;margin:18px 0;padding:16px}
button,select{border:1px solid #bdcdd7;border-radius:8px;padding:9px;background:white;margin:5px 2px;color:#123;font-size:14px}
.active{color:white;background:#104868} .bar{height:12px;border-radius:3px;background:#e6edf1;margin:6px 0 14px}.bar div{height:100%;border-radius:3px}
table{width:100%;font-variant-numeric:tabular-nums;border-collapse:collapse;font-size:14px}td,th{text-align:right;border-bottom:1px solid #e5e9ef;padding:7px 3px}td:first-child,th:first-child{text-align:left} .scroll{overflow:auto}td{white-space:nowrap} b{color:#0b615a}
</style><small>IPFS ACCELERATOR · R72 · 2026-12-20</small>
<h1>香港新币图片首访</h1>
从 Solana 链上通知到读完原图，包含 metadata 解析。每轮 150 秒，失败保留在分母中。
<nav id="tabs"></nav><div id="note"></div>
<section><strong>时限内完成</strong> <select id="limit"><option value="500">500 ms</option><option value="1000">1 秒</option><option value="3000">3 秒</option><option value="10000">10 秒</option></select><div id="plots"></div>
<div id="delta"></div></section>
<section><strong>逐币耗时 · ms</strong><select id="filter"><option value="all">全部事件</option><option value="gain">仅预热组赶上时限</option><option value="lose">仅按需组赶上时限</option><option value="join">预热组接入在途 metadata</option></select>
<div class="scroll"><table><thead><tr><th>Mint</th><th>原生</th><th>按需</th><th>预连接</th><th>预热组</th></tr></thead><tbody id="detail"></tbody></table></div>
<small>绿色表示赶上时限。横线为失败，悬停可看失败类型和 metadata 路径。筛选仅作用于逐币表，赶上时限的比较限按需与预热两组。</small></section>
<script>/**source: 用户要求验证香港新币加载收益, summary: 离线切换真实窗口和配对耗时筛选 **/
const sets="""+json.dumps(sets).replace('<','\\u003c')+""";
const $=id=>document.getElementById(id), names=['原生 Kubo','按需定向','预连接后按需','预热组'], notes=['A · 启动时无邻居，原生结果仅作故障记录。','B · 四组空仓库，临时订阅异常。只用前三组评估加速。','C · 三组空仓库与常驻预热实测。常驻缓存和节点邻居可能影响差异。'];
let idx=2;
function draw(){
 const {peers,data}=sets[idx],t=+$('limit').value,hit=r=>r[0]!==null&&r[0]<=t;
 $('tabs').innerHTML=['A · 无邻居','B · 空仓库','C · 常驻'].map((x,i)=>'<button class="'+(i===idx?'active':'')+'" onclick="idx='+i+';draw()">'+x+'</button>').join('');
 $('note').textContent=notes[idx]+' 启动邻居数依次为 '+peers.join(' / ')+'。';
 $('plots').innerHTML=names.map((name,i)=>{
 const n=data.filter(([k,r])=>hit(r[i])).length,p=100*n/data.length;
 const ok=data.map(([k,r])=>r[i][0]).filter(x=>x!==null).sort((a,b)=>a-b),m=ok.length,med=m?Math.round((ok[Math.floor((m-1)/2)]+ok[Math.floor(m/2)])/2):'—',tail=m?Math.round(ok[Math.ceil(.95*m)-1]):'—';
 return name+' <strong>'+n+'/'+data.length+' · '+p.toFixed(1)+'%</strong> <small>成功 P50 / P95　'+med+' / '+tail+' ms</small><div class="bar"><div style="background:'+['#8499ab','#2f729a','#6181ca','#008c7a'][i]+';width:'+p+'%"></div></div>'}).join('');
 const gain=r=>hit(r[3])&&!hit(r[1]),lose=r=>!hit(r[3])&&hit(r[1]);
 $('delta').textContent=idx===1?'订阅故障窗口不用于估算预热收益。':'对比按需，预热组多赶上 '+data.filter(([k,r])=>gain(r)).length+' 个，同时错过 '+data.filter(([k,r])=>lose(r)).length+' 个。';
 const test={gain,lose,all:()=>true,join:r=>r[3][1]==='join_warm'}[$('filter').value];
 $('detail').innerHTML=data.filter(([k,r])=>test(r)).map(([k,r])=>'<tr><td title="'+k+'">'+k.slice(0,5)+'…'+k.slice(-4)+'</td>'+r.map(v=>'<td title="'+(v[1]||'')+' '+(v[2]||'')+'">'+(v[0]===null?'—':hit(v)?'<b>'+Math.round(v[0])+'</b>':Math.round(v[0]))+'</td>').join('')+'</tr>').join('')
}
$('limit').onchange=$('filter').onchange=draw;draw()</script></html>""")
