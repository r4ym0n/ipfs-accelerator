"""Go overlay used only to build the separate tracing binary."""
import json
from pathlib import Path
out=Path(__file__).resolve().parent
src=out.parents[1]/'internal/engine'
mapping={}
for name in ('bitswap.go','server.go'):
    path=src/name
    text=path.read_text()
    if name=='bitswap.go':
        text=text.replace('import (','import (\n"encoding/json"\n"os"')
        text=text.replace('ch := make(chan blocks.Block, 1)','''start := time.Now()
    var connected,opened,reply int64
    defer func(){ trace51("ask",c,s.addr.ID.String(),start,connected,opened,reply) }()
    ch := make(chan blocks.Block, 1)''')
        text=text.replace('st, e := n.h.NewStream','connected=time.Since(start).Microseconds()\n st, e := n.h.NewStream')
        text=text.replace('defer st.Close()', 'opened=time.Since(start).Microseconds()\n defer st.Close()')
        text=text.replace('case b := <-ch:\n\t\treturn b','case b := <-ch:\n if b!=nil {reply=time.Since(start).Microseconds()}\n return b')
        text=text.replace('p := c.Prefix()', 'start := time.Now()\np := c.Prefix()')
        text=text.replace('return r, nil','trace51("verified",c,r.id.String(),start,int64(len(r.block.RawData())),0,0)\n return r, nil')
        text+="""
var traceFile = func() *os.File {
    f,e:=os.OpenFile("trace51.jsonl",os.O_CREATE|os.O_APPEND|os.O_WRONLY,0600)
    if e!=nil {panic(e)}
    return f
}()
func trace51(kind string,c cid.Cid,peer string,t time.Time,a,b,d int64) {
    elapsed:=time.Since(t).Microseconds()
    json.NewEncoder(traceFile).Encode(map[string]any{"stage":kind,"cid":c.String(),"peer":peer,"start":t.UnixMicro(),"us":elapsed,"a":a,"b":b,"d":d})
}
"""
    else:
        text=text.replace('f.writing += time.Since(t)','trace51("put",b.Cid(),"",t,0,0,0)\nf.writing += time.Since(t)')
        text=text.replace('f.elapsed = time.Since(f.started)','''f.elapsed = time.Since(f.started)
        ok:=int64(0); if e==nil {ok=1}
        trace51("finish",c,peer,f.started,ok,f.writing.Microseconds(),int64(f.count))''')
    (out/(name+'.overlay')).write_text(text)
    mapping[str(path)]=str(out/(name+'.overlay'))
(out/'overlay.json').write_text(json.dumps({'Replace':mapping}))
