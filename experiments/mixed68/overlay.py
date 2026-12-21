"""Test-only Go overlay. Change scheduling only, keep validation and deadlines."""
from pathlib import Path
import json
out=Path(__file__).resolve().parent
src=out.parent/'trace51'
mapping={}
for name in ('bitswap.go','server.go'):
    p=out.parents[1]/'internal/engine'/name
    text=(src/(name+'.overlay')).read_text()
    if name=='bitswap.go':
        before=text.index('for start := 0; start < len(todo); start += 4 {')
        after=text.index('type response struct',before)
        text=text[:before]+'''for start := 0; start < len(todo); {
            width := 1
            if depth > 0 {
                width = reserve68(root,len(todo)-start)
            }
            part := todo[start:start+width]
            start += width
            '''+text[after:]
        original='go func() { r, e := n.block(ctx, c); ready <- response{c, r, e} }()'
        assert text.count(original)==1
        text=text.replace(original,'''go func(child bool) {
            r, e := n.block(ctx,c)
            if child { pending68.Add(-1) }
            ready <- response{c,r,e}
        }(depth>0)''')
        text=text.replace('import (','import (\n"sync/atomic"')
        text+="""
// Budget is per accelerator process. Never block the root or starve a large file.
var pending68 atomic.Int64
func reserve68(root cid.Cid, remaining int) int {
    for {
        used := pending68.Load()
        width := min(remaining, min(8, max(2, 12-int(used))))
        if pending68.CompareAndSwap(used,used+int64(width)) {
            trace51("window",root,"",time.Now(),used,int64(width),int64(remaining))
            return width
        }
    }
}
"""
    dest=out/(name+'.overlay')
    dest.write_text(text)
    mapping[str(p)]=str(dest)
mapping[str(out.parents[1]/'internal/engine/window68_test.go')]=str(out/'window_test.go.overlay')
(out/'overlay.json').write_text(json.dumps({'Replace':mapping}))
