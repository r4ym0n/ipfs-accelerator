"""Offline report. Embed only numeric timings from the paired trial."""
import json
from pathlib import Path
rows=sorted((r for r in (json.loads(l) for l in Path('pairs.log').read_text().splitlines()) if r.get('event')=='pair'),key=lambda r:r['seq'])
seen=set()
images=set()
data=[]
for r in rows:
    image=r['A'].get('image') or r['B'].get('image')
    data.append([r['gap'],r['offset'],r['A'].get('ms'),r['B'].get('ms'),int(r['cid'] not in seen),int(bool(image) and image not in images)])
    images.add(image)
    seen.add(r['cid'])
html="""<!doctype html><html lang=zh-CN><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1">
<title>香港 · 新币头像加载实测</title>
<style>
body{font:16px/1.6 system-ui;color:#14263c;background:#f1f6fa;margin:auto;padding:4vw;max-width:970px}main{background:white;border-radius:18px;padding:3vw}h1{line-height:1.3}small,footer{color:#44596b}button,select{border:1px solid #a2b7cb;background:#fff;padding:8px;margin:4px;border-radius:7px;color:inherit;font:inherit}button.on{color:#fff;background:#193a59}svg{width:100%;display:block}table{width:100%;text-align:right;border-collapse:collapse;white-space:nowrap}th,td{border-bottom:1px solid #dae3ed;padding:8px}td:first-child,th:first-child{text-align:left}.a{color:#295baa}.b{color:#08745d}.scroll{overflow:auto}footer{margin-top:18px}strong{font-variant-numeric:tabular-nums}label{display:inline-block;margin-left:8px}</style>
<small>R206　/　香港　/　BSC Flap　/　2026-12-22</small>
<h1>预热提前多久，用户能少等多久？</h1>
<p>从同一事件出发，两台独立 Kubo 同时接受用户请求。A 返回原图，B 从事件到达时开始预热，返回最长边 240 像素的 WebP。每个事件只分配一个请求时点。</p>
<main><strong>模拟用户在事件后多久请求</strong><div id=groups></div>
<select id=mode aria-label="计时起点"><option value=0>从用户请求开始计时</option><option value=1>从事件到达开始计时</option></select>
<select id=unique aria-label="去重"><option value="0">全部事件</option><option value="4">每个 Metadata CID 首次出现</option><option value="5">每张图片 CID 首次出现</option></select>
<p id=desc></p><b class=a>━ A · Kubo 原图</b>　<b class=b>━ B · 预热和缩略图</b>
<svg viewBox="0 0 810 310" role="img" aria-label="给定时间内完成加载的累计比例"></svg>
<div class=scroll><table><thead><tr><th>方案</th><th>P50</th><th>P95</th><th>≤200 ms</th><th>≤1 s</th><th>≤5 s</th><th>完成</th></tr></thead><tbody></tbody></table></div>
<small>横轴为毫秒，按对数间距显示。纵轴为累计完成率，分母包括失败。P50 与 P95 只计完整下载并解码的成功请求，单位为毫秒。曲线在 10 秒处截断。</small></main>
<footer>每组使用不同的新币事件。混合样本的比例由实验轮换决定，不能直接代表线上用户分布。选择从事件计时后，模拟等待时间一并计入。独立节点的其他 peer 和外部网关缓存可能不同。本实验只测到实验机首帧解码，不含客户端网络。</footer>
<script>
const rows=DATA;
const el=s=>document.querySelector(s);
let gap=-1;
for(const g of [-1,0,500,1000]){const b=document.createElement('button'); b.textContent=g<0?'全部':g+' ms';b.dataset.gap=g;b.onclick=()=>{gap=g;draw()};el('#groups').append(b)}
function draw(){
document.querySelectorAll('button').forEach(b=>b.className=Number(b.dataset.gap)===gap?'on':'');
const a=rows.filter(r=>(gap<0||r[0]===gap)&&(!Number(el('#unique').value)||r[Number(el('#unique').value)]));
const n=a.length,plus=Number(el('#mode').value);
const t=(r,k)=>r[k]==null?Infinity:r[k]+plus*r[1];
const paired=a.filter(r=>r[2]!=null&&r[3]!=null);
el('#desc').textContent='共 '+n+' 个事件，双方都成功的 '+paired.length+' 对中，B 更快 '+paired.filter(r=>r[3]<r[2]).length+' 次。';
const x=v=>60+Math.min(4,Math.log10(Math.max(1,v)))*180;
let svg='',table='';
for(let i=0;i<=4;i++){let y=262-i*60;svg+='<path stroke="#dce6ee" d="M60 '+y+' H780"/><text x="50" y="'+(y+5)+'" text-anchor="end">'+i*25+'%</text>'}
for(let v of [1,10,100,200,500,1000,3000,5000,10000]){svg+='<text x="'+x(v)+'" y="288" text-anchor="middle">'+v+'</text>'}
for(let k of [2,3]){
const values=a.map(r=>t(r,k)).filter(Number.isFinite).sort((a,b)=>a-b);
const m=values.length, fmt=v=>v==null?'—':v.toFixed(1);
let d='M60 262';values.forEach((v,i)=>{if(v<=10000)d+=' H'+x(v)+' V'+(262-240*(i+1)/n)});d+=' H780';
svg+='<path stroke="'+(k===2?'#295baa':'#08745d')+'" stroke-width="3" fill="none" d="'+d+'"/>';
const p50=m?(values[(m-1)>>1]+values[m>>1])/2:null;
table+='<tr><th>'+(k===2?'A':'B')+'</th><td>'+fmt(p50)+'</td><td>'+fmt(values[Math.ceil(m*.95)-1])+'</td>'+[200,1000,5000].map(v=>'<td>'+values.filter(t=>t<=v).length+'/'+n+'</td>').join('')+'<td>'+m+'/'+n+'</td></tr>';
}
el('svg').innerHTML=svg;el('tbody').innerHTML=table}
el('#mode').onchange=draw;el('#unique').onchange=draw;draw();
</script></html>"""
Path('latency.html').write_text(html.replace('const rows=DATA;', 'const rows='+json.dumps(data,allow_nan=False)+';'))
