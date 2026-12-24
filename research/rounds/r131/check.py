# /**source: 用户要求预过滤广告实验，summary: 在离线报表中检查三次独立窗口和移动布局**/
from playwright.sync_api import sync_playwright
from pathlib import Path
with sync_playwright() as pw:
    browser=pw.chromium.launch()
    for w in (1366,390):
        p=browser.new_page(viewport={'width':w,'height':840})
        p.goto(Path('docs/results/r131.html').resolve().as_uri())
        assert p.locator('tr').count()==16 and p.locator('.bar').count()==4
        assert p.locator('body').bounding_box()['width']<=w
        print(w,p.locator('article').all_inner_texts())
    browser.close()
