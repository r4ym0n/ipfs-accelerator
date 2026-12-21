from stats import load
import sys,json
allrows=[]
for idx,path in enumerate(sys.argv[1:],1):
    d,e,p,m,h,s=load(path)
    for k,x in e.items():
        times=[round(1000*(t[k]['t0']-x['t0'])) if k in t else None for t in (m,h)]
        totals=[round(p[k][a]['logo_end'],3) if a in p[k] and p[k][a]['ok'] else None for a in ['demand','light','assist']]
        allrows.append([idx,k[:5]+'…'+k[-4:],*times,s.get(k,{}).get('status','none'),*totals])
print("""<!doctype html><html lang="zh"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>R82 · 新币图片首访</title><style>
body{margin:auto;max-width:950px;padding:18px;color:#1c3646;font:15px/1.6 system-ui;background:#f4f7f9}section{background:white;padding:15px;border-radius:12px;margin:16px 0}small{color:#526777}h1{margin:4px 0;font-size:clamp(20px,4vw,32px)}select{padding:7px;background:white;border:1px solid #abcdde;border-radius:7px;margin:3px 5px 3px 0;font-size:14px}table{font-size:14px;white-space:nowrap;border-collapse:collapse;width:100%;font-variant-numeric:tabular-nums}td,th{padding:7px 4px;border-bottom:1px solid #e3eaef;text-align:right}td:first-child,th:first-child{text-align:left}.ok{color:#006d56;font-weight:650}.bar{height:10px;background:#edf1f6;border-radius:5px;margin:5px 0 10px}.bar div{border-radius:5px;height:100%}#summary{margin-top:12px}</style>
<small>IPFS ACCELERATOR · R82 · 香港与 VM · 2026-12-21</small>
<h1>拿到图片提示后，首访能快多少？</h1>
用户从收到链上创建事件开始计时，依次获取 metadata 和原图。轻量组收到 PumpDev 提示后提前取块。叠加组还可以在等 metadata 时使用公开新币列表的图片提示。
<section>
<select id="window"></select><select id="scope"><option value="all">全部有效根</option><option value="launch">实际投递图片请求</option><option value="late">图片提示已迟</option></select>
<select id="limit"><option value="500">500 ms</option><option value="1000">1 秒</option><option value="3000">3 秒</option><option value="10000">10 秒</option></select>
<div id="summary"></div><small>比较以全部有效根为准。触发情况与叠加组自身下载速度有关。筛选后只能描述该组样本。</small></section>
<section><small>单位 ms。前两列时差为负表示早于链上。横线表示未匹配或失败，绿色表示在时限内完成。</small><div style="overflow:auto"><table><thead><tr><th>Mint</th><th>PumpDev</th><th>图片提示</th><th>图片处理</th><th>按需</th><th>轻量</th><th>叠加</th></tr></thead><tbody id="rows"></tbody></table></div></section>
<script>/**source: 用户要求验证 IPFS 加速, summary: 离线筛选逐币的三组延迟 **/
const all="""+json.dumps(allrows).replace('<','\\u003c')+""";
const el=id=>document.getElementById(id), tag={late:'已迟',launch:'投递',busy:'繁忙',none:'无',expired:'过期',unsupported:'不支持'};
el('window').innerHTML=[...new Set(all.map(r=>r[0]))].map(i=>'<option value="'+i+'">'+(i===3?'香港':'VM 第 '+i+' 轮')+'</option>').join('')+'<option value="0">VM 两轮合并</option>';
if(all.some(x=>x[0]===3))el('window').value='3';
function draw(){const ms=+el('limit').value,k=el('scope').value,w=+el('window').value;
const r=all.filter(x=>(w?x[0]==w:x[0]<=2)&&(k=='all'||x[4]==k)),ok=v=>v!=null&&v<=ms;
el('summary').innerHTML=['按需','轻量','轻量 + 图片提示'].map((s,i)=>{const n=r.filter(x=>ok(x[5+i])).length,a=r.length?100*n/r.length:0;
return s+'　'+n+'/'+r.length+'　'+a.toFixed(1)+'%<div class="bar"><div style="width:'+a+'%;background:'+['#879bab','#1065a8','#00977a'][i]+'"></div></div>'}).join('');
el('rows').innerHTML=r.map(x=>'<tr><td>'+x[1]+'</td><td>'+(x[2]??'—')+'</td><td>'+(x[3]??'—')+'</td><td>'+tag[x[4]]+'</td>'+x.slice(5).map(v=>'<td class="'+(ok(v)?'ok':'')+'">'+(v==null?'—':Math.round(v))+'</td>').join('')+'</tr>')}
for(const id of ['scope','limit','window'])el(id).onchange=draw;draw()</script></html>""")
