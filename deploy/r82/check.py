# /**source: 用户要求验证香港实验与本地效果, summary: 核验离线的时限筛选、分组和总计 **/
from stats import load
import sys,os
from pathlib import Path
from playwright.sync_api import sync_playwright
os.environ['PLAYWRIGHT_BROWSERS_PATH']=str(Path('.browser-cache').resolve())
sets=[load(path) for path in sys.argv[1:]]
with sync_playwright() as pw:
    b=pw.chromium.launch()
    for width in (390,1280):
        t=b.new_page(viewport={'width':width,'height':800})
        t.goto(Path('docs/results/r82.html').resolve().as_uri())
        for idx in range(len(sets)+1):
            t.select_option('#window',str(idx))
            for scope in ('all','launch','late'):
                t.select_option('#scope',scope)
                rows=[r for i,(_,e,p,m,h,s) in enumerate(sets,1) if idx==i or (not idx and i<=2) for k,r in p.items() if scope=='all' or s.get(k,{}).get('status')==scope]
                assert t.locator('#rows tr').count()==len(rows)
                for ms in (500,1000,3000,10000):
                    t.select_option('#limit',str(ms))
                    assert t.locator('.ok').count()==sum(v['ok'] and v['logo_end']<=ms for r in rows for v in r.values())
            assert t.locator('body').bounding_box()['width']<=width
        print('width',width,'ok')
    b.close()
