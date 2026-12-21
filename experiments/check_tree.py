# /**source: 用户要求整理研究树, summary: 检查本地研究树所有链接、搜索、折叠及手机宽度布局**/
from pathlib import Path
import os,re
from playwright.sync_api import sync_playwright
root=Path(__file__).resolve().parents[1]
docs=root/'docs'
total=len(list((docs/'rounds').glob('R[0-9][0-9]*.md')))
os.environ['PLAYWRIGHT_BROWSERS_PATH']=str(root/'.browser-cache')
for item in re.findall(r'\]\(([^)]+)\)',(docs/'RESEARCH_TREE.md').read_text()):
    assert (docs/item).is_file(),item
with sync_playwright() as pw:
    browser=pw.chromium.launch()
    for width in (1366,390):
        p=browser.new_page(viewport=dict(width=width,height=840))
        p.goto((docs/'research-tree.html').as_uri())
        for a in p.locator('a').all():
            url=a.get_attribute('href')
            if url.startswith('#'):assert p.locator(url).count()==1
            else:assert (docs/url).is_file(),url
        p.locator('#expand').click()
        assert p.locator('details[open] a:visible').count()==total
        assert p.locator('body').bounding_box()['width']<=width
        assert p.evaluate('/**source: 用户要求整理研究树, summary: 检查页面是否横向溢出**/ () => document.documentElement.scrollWidth')<=width
        for term in ('R65','NATS','GMGN','香港'):
            p.locator('input').fill(term)
            assert p.locator('details[open]:visible').count()>=1
        p.locator('#reset').click()
        assert not p.locator('details[open]').count()
        print(width,p.locator('details').count(),'branches,',total,'links verified')
        p.close()
    browser.close()
