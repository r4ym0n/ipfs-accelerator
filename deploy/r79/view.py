from data79 import load
import json,sys
d,p,h=load(sys.argv[1])
rows=[]
for i,(k,(a,b)) in enumerate(p.items()):
    r=h.get(k)
    rows.append([i+1,k[:5]+'…'+k[-4:],r['why'] if r else 'none',round(1000*(r['t0']-a['t0'])) if r else None,*[round(v.get('metadata_end',-1)) for v in (a,b)],*[round(v['logo_end'],3) if v['ok'] else None for v in (a,b)]])
print("""<!doctype html><html lang="zh"><meta name="viewport" content="width=device-width, initial-scale=1"><meta charset="utf-8"><title>香港新币图片加载对照</title><style>
body{font:15px/1.6 system-ui;margin:0 auto;max-width:960px;background:#f5f7fa;color:#16344c;padding:16px}section{padding:16px;border-radius:12px;background:white;margin:12px 0}h1{font-size:24px;margin:6px 0}small{color:#516b7e}select{padding:8px;font-size:15px}table{width:100%;border-collapse:collapse;font-variant-numeric:tabular-nums}td,th{padding:7px;white-space:nowrap;text-align:right;border-bottom:1px solid #e3e9ed}td:first-child{text-align:left}.fast{color:#08735a;font-weight:650}.slow{color:#af4827}#summary{margin:12px 0}p{margin:6px 0}td span{display:block;height:4px;background:#367197;border-radius:2px}td:last-child span{background:#139171}</style>
<small>IPFS ACCELERATOR · R79 · 香港 · 2026-12-21</small><h1>PumpDev 轻量预取能省多少时间？</h1>
<p>从收到链上通知开始计时，单位为毫秒。两端均读取 metadata 并核对原图。预取组在 PumpDev 先到时提前发起定向请求。提示到达时间为负数表示早于链上。两节点启动时均无 Kubo 邻居，定向旁路独立连接。</p>
<section><select id="scope"><option value="all">全部有效根</option><option value="launch">提示早于链上</option><option value="late">提示晚于或同时到达</option><option value="none">无可用提示</option></select>
<div id="summary"></div><small>蓝线为按需总耗时，绿线为预取组总耗时，超过 1 秒按满格显示。短横线代表无记录或失败。筛选分组按消息时序划分，重复根可能已有缓存，整体效果请看全部有效根。</small>
<div style="overflow:auto"><table><thead><tr><th>Mint</th><th>提示到达</th><th>时序</th><th>按需 Meta</th><th>预取 Meta</th><th>按需原图</th><th>预取原图</th></tr></thead><tbody id="rows"></tbody></table></div></section>
<script>/**source: 用户要求实测 IPFS 加速, summary: 离线筛选香港逐币配对，不发起联网请求 **/
const data="""+json.dumps(rows).replace('<','\\u003c')+""";
const el=k=>document.getElementById(k), label={launch:'先到',late:'未领先',none:'无提示',budget:'并发上限'};
function render(){
const d=data.filter(x=>el('scope').value==='all'||x[2]===el('scope').value);
const count=i=>d.filter(x=>x[i]!=null&&x[i]<=500).length;
el('summary').textContent=d.length+' 个样本中，500 ms 内完成的有按需组 '+count(6)+' 个，预取组 '+count(7)+' 个。';
const bar=x=>x==null?'<td>—</td>':'<td class="'+(x<=500?'fast':'slow')+'">'+x+'<span style="width:'+Math.min(100,x/10)+'%"></span></td>';
el('rows').innerHTML=d.map(x=>'<tr><td>'+x[1]+'</td><td>'+(x[3]??'—')+'</td><td>'+label[x[2]]+'</td><td>'+(x[4]<0?'—':x[4])+'</td><td>'+(x[5]<0?'—':x[5])+'</td>'+bar(x[6])+bar(x[7])+'</tr>').join('')}
el('scope').onchange=render;render()</script></html>""")
