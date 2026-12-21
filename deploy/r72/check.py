# /**source: 用户要求查看香港加速效果, summary: 仅验证本地离线报告的窗口切换与统计筛选 **/
import os,json
from pathlib import Path
from playwright.sync_api import sync_playwright
os.environ['PLAYWRIGHT_BROWSERS_PATH']=str(Path('.browser-cache').resolve())
with sync_playwright() as p:
    b=p.chromium.launch()
    for width in (390,1280):
        t=b.new_page(viewport={'width':width,'height':800})
        t.goto(Path('docs/results/r72.html').resolve().as_uri())
        for i,k in enumerate('abc'):
            t.locator('button').nth(i).click()
            t.select_option('#filter','all')
            rows=list(map(json.loads,Path('runs/hk72-'+k+'/events.jsonl').open()))
            n=sum(r['kind']=='chain' and bool(r['meta']) for r in rows)
            assert t.locator('#detail tr').count()==n
            for ms in (500,1000,3000,10000):
                t.select_option('#limit',str(ms))
                for j,a in enumerate(('native','control','connect','warm')):
                    c=sum(r.get('arm')==a and r['ok'] and r['logo_end']<=ms for r in rows)
                    assert t.locator('#plots strong').nth(j).inner_text().startswith(f'{c}/{n} ')
            t.select_option('#filter','join')
            assert t.locator('#detail tr').count()==sum(r.get('arm')=='warm' and r.get('metadata_flight')=='join_warm' for r in rows)
            assert t.locator('body').bounding_box()['width']<=width
        print(width,'OK')
    b.close()
