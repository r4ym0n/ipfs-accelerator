from pathlib import Path
import json
out=Path(__file__).resolve().parent
src=out.parent/'trace51'
mapping={}
for name in ('bitswap.go','server.go'):
    p=out.parents[1]/'internal/engine'/name
    text=(src/(name+'.overlay')).read_text()
    if name=='bitswap.go':
        assert text.count('start += 4')==text.count('start+4, len(todo)')==1
        text=text.replace('start += 4','start += 8').replace('start+4, len(todo)','start+8, len(todo)')
    dest=out/(name+'.overlay')
    dest.write_text(text)
    mapping[str(p)]=str(dest)
(out/'overlay.json').write_text(json.dumps({'Replace':mapping}))
