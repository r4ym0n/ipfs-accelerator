"""Build an isolated accelerator with server-side admission tracing and bounded demand backlog."""
from pathlib import Path
import json
out=Path(__file__).resolve().parent
src=out.parent/'trace51'
mapping={}
for name in ('bitswap.go','server.go'):
    text=(src/(name+'.overlay')).read_text()
    if name=='server.go':
        text=text.replace('import (','import (\n"os"')
        text=text.replace('active map[cid.Cid]*flight','active map[cid.Cid]*flight\n pending []waiting69\n retry bool')
        text=text.replace('pool := &flights{active:', 'pool := &flights{retry:os.Getenv("LAB_QUEUE69")=="1", active:')
        text=text.replace('return nil, "busy"', '''trace51("saturated",c,origin,time.Now(),int64(len(p.active)),int64(len(p.pending)),0)
        if demand && p.retry {
            for _,w:=range p.pending {
                if w.c.Equals(c) { return nil,"join_queue" }
            }
            if len(p.pending)<6 {
                p.pending=append(p.pending,waiting69{c,run,time.Now()})
                return nil,"queued"
            }
        }
        return nil,"busy"''')
        text=text.replace('f := &flight{done:', '''return p.startLocked(c,origin,run),"start"
}
type waiting69 struct {
    c cid.Cid
    run func(*flight)
    at time.Time
}
func (p *flights) startLocked(c cid.Cid,origin string,run func(*flight)) *flight {
    f := &flight{done:''')
        text=text.replace('close(f.done)','''close(f.done)
        for len(p.pending)>0 && len(p.active)<6 {
            w:=p.pending[0]
            p.pending[0]=waiting69{}
            p.pending=p.pending[1:]
            if time.Since(w.at)>1500*time.Millisecond {
                trace51("expired",w.c,"",w.at,0,0,0)
                continue
            }
            if p.active[w.c]==nil {
                trace51("resumed",w.c,"",w.at,0,0,0)
                p.startLocked(w.c,"demand",w.run)
            }
        }''')
        text=text.replace('return f, "start"','return f')
        assert 'p.startLocked' in text and 'join_queue' in text
    dest=out/(name+'.overlay')
    dest.write_text(text)
    mapping[str(out.parents[1]/'internal/engine'/name)]=str(dest)
mapping[str(out.parents[1]/'internal/engine/queue69_test.go')]=str(out/'queue_test.go.overlay')
(out/'overlay.json').write_text(json.dumps({'Replace':mapping}))
