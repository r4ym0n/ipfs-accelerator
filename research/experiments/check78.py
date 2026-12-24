# /**source: 用户要求验证香港 P0 效果, summary: 离线核对报告筛选和总数 **/
import os,sys
from stats78 import load
from pathlib import Path
from playwright.sync_api import sync_playwright
os.environ['PLAYWRIGHT_BROWSERS_PATH']=str(Path('.browser-cache').resolve())
_,pairs,hints=load('runs/r78/events.jsonl')
with sync_playwright() as pw:
    b=pw.chromium.launch()
    for width in (390,1280):
        t=b.new_page(viewport={'width':width,'height':800})
        t.goto(Path('docs/results/r78.html').resolve().as_uri())
        for key in ('all','launch','none','late'):
            t.select_option('#scope',key)
            u=[v for k,v in pairs.items() if key=='all' or hints.get(k,{}).get('why','none')==key]
            assert len(u)==t.locator('#rows tr').count()
            assert sum(x['ok'] and x['logo_end']<=500 for pair in u for x in pair)==t.locator('.fast').count()
        assert t.locator('body').bounding_box()['width']<=width
        print(width,'OK')
    b.close()
