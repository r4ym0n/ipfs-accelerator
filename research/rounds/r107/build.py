from pathlib import Path
import json
s=Path('runs/r92/probe.go').read_text()
def edit(a,b):
    global s
    assert s.count(a)==1,a
    s=s.replace(a,b)
edit('"context"','"context";"io";"net/http"')
edit('answers := make(chan result, len(n.sources))','''answers := make(chan result,len(n.sources)+1)
    count:=len(n.sources)
    if !halt107.Load(){select{
    case slots107<-struct{}{}:
        count++
        go func(){defer func(){<-slots107}();answers<-fetch107(ctx,c)}()
    default:
    }}''')
edit('for range n.sources {','for range count {')
edit('return r, nil','''json.NewEncoder(trace85).Encode(map[string]any{"winner":r.id.String(),"rootBlock":c.String(),"at":time.Now().UnixMicro()})
                return r,nil''')
s+=Path('research/rounds/r107/http.go.txt').read_text()
d=Path('runs/r107').resolve()
d.mkdir(exist_ok=True)
(d/'probe.go').write_text(s)
(d/'overlay.json').write_text(json.dumps({'Replace':{str(Path('internal/engine/bitswap.go').resolve()):str(d/'probe.go')}}))
tests=json.loads((d/'overlay.json').read_text())
tests['Replace'][str(Path('internal/engine/http107_test.go').resolve())]=str(Path('research/rounds/r107/test.go.txt').resolve())
(d/'tests.json').write_text(json.dumps(tests))
