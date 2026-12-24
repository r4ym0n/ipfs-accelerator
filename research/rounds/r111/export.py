import sys,csv
from pathlib import Path
from goal import window
w=csv.writer(sys.stdout)
w.writerow(['轮次','窗口','mint','事件时间 Unix 秒','metadata CID','类型','图片 CID','对照完整 ms','加速完整 ms','加速 metadata 完成 ms','metadata 状态','metadata 胜方','图片胜方','加速图片字节','低于 200 ms'])
for p in map(Path,sys.argv[1:]):
    for x in window(p):
        e=x['event']
        b=x.get('base',{})
        a=x.get('race',{})
        def end(r):return round(r['logo_end'],3) if r.get('ok') else ''
        w.writerow([p.parent.name,p.name,e['token'],e['t0'],e['meta'],e.get('uri_kind','root' if e['meta'] else 'unclassified'),a.get('image'),end(b),end(a),a.get('metadata_end'),a.get('metadata_flight'),a.get('metadata_winner'),a.get('logo_winner'),a.get('logo_bytes'),int(a.get('ok') and a['logo_end']<200 or 0)])
