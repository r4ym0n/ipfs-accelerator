# /**source: 用户要求全量验收, summary: 离线核对香港实测报表在桌面与手机宽度的显示和计数**/
import json,csv
from pathlib import Path
from playwright.sync_api import sync_playwright
d=Path('docs/results')
s=json.loads((d/'r115.json').read_text())['all']['race']
rows=list(csv.DictReader((d/'r115.csv').open(encoding='utf-8-sig')))
assert len(rows)==s['n']
assert sum(bool(r['加速 ms']) for r in rows)==s['ok']
with sync_playwright() as p:
    b=p.chromium.launch()
    for width in [1366,390]:
        page=b.new_page(viewport={'width':width,'height':830})
        page.goto((d/'r115.html').resolve().as_uri())
        assert page.locator('table tr').count()>=11
        assert page.locator('body').bounding_box()['width']<=width
        print(width,page.locator('b').inner_text())
        page.close()
    b.close()
