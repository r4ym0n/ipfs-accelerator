# /**source: 用户要求对照香港新币加速实验，summary: 在桌面和手机宽度核验离线筛选与逐条明细**/
from pathlib import Path
from playwright.sync_api import sync_playwright
import os,json
root=Path.cwd()
os.environ['PLAYWRIGHT_BROWSERS_PATH']=str(root/'.browser-cache')
with sync_playwright() as pw:
    browser=pw.chromium.launch()
    for w in [390,1366]:
        p=browser.new_page(viewport=dict(width=w,height=844))
        errors=[]
        p.on('pageerror',lambda e:errors.append(str(e)))
        p.goto((root/'docs/results/r109.html').as_uri())
        for id in ['106','107','109']:
            p.locator('[data-id="'+id+'"]').click()
            for mode in ['','std','rev']:
                p.locator('#win').select_option(mode)
                events=[x for d in (root/'runs'/('r'+id)).glob(mode+'*-*') for x in map(json.loads,(d/'events.jsonl').read_text().splitlines()) if x['kind']=='chain' and x['meta']]
                assert p.locator('details').count()==len(events)>0,(w,id,mode,len(events),p.locator('details').count(),errors)
                p.locator('details summary').first.click()
                p.locator('#filter').select_option('newi')
                assert p.locator('details').count()>0
                assert p.evaluate('/**source: 用户实验对照，summary: 检查页面宽度**/ () => document.documentElement.scrollWidth')<=w
                p.locator('#filter').select_option('')
        assert not errors,errors
        print('verified',w)
        p.close()
