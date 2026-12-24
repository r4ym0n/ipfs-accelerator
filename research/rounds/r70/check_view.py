# /**source: 用户希望看到实际效果, summary: 核对香港本地对照页的筛选、行数和移动端可读性**/
import sys,os,json
from pathlib import Path
from playwright.sync_api import sync_playwright
root=Path(__file__).resolve().parents[3]
os.environ['PLAYWRIGHT_BROWSERS_PATH']=str(root/'.browser-cache')
with sync_playwright() as pw:
    b=pw.chromium.launch()
    for name in sys.argv[1:]:
        n=sum(x['kind']=='chain' and bool(x['meta']) for x in map(json.loads,(root/f'runs/hk70-{name}/events.jsonl').open()))
        for w in (390,1280):
            p=b.new_page(viewport={'width':w,'height':800})
            p.goto((root/f'docs/results/r70-hk{name}.html').as_uri())
            assert p.locator('article:visible').count()==n
            for i in (1,2,3,0):
                p.locator('button').nth(i).click()
                expected=n if not i else p.locator(f'article[data-k="{i}"]' if i<3 else 'article[data-j="1"]').count()
                assert p.locator('article:visible').count()==expected
            p.locator('summary').first.click()
            assert p.locator('details[open]').count()==1
            print(name,w,n)
            p.close()
    b.close()
