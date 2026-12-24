from pathlib import Path
import json
out=Path('runs/r92').resolve()
out.mkdir(exist_ok=True)
s=Path('runs/r87/probe.go').read_text()
def edit(a,b):
    global s
    assert s.count(a)==1,a
    s=s.replace(a,b)
edit('"context"','"context"; "strings"; "github.com/libp2p/go-libp2p/p2p/protocol/ping"')
edit('type Network struct {','type Network struct {slot int;routes []*route92;shutdown context.CancelFunc;')
edit('return n, nil','if len(addresses)>1{if err:=n.prepare92(addresses);err!=nil{n.Close();return nil,err}};return n,nil')
edit('return n.h.Close()', 'if n.shutdown!=nil{n.shutdown()};for _,p:=range n.routes{if p.n!=n{p.n.Close()}};return n.h.Close()')
edit('status := "connect"','status := "connect";conn,ip:="",""')
edit('defer st.Close()', 'defer st.Close();conn=st.Conn().ID();ip=st.Conn().RemoteMultiaddr().String()')
edit('"attempt": ctx.Value(key85{})','"slot":n.slot,"conn":conn,"ip":ip')
edit('for id, s := range n.sources {','for id :=range n.sources {')
edit('answers <- result{n.ask(ctx, s, c), id}', 'route:=n.select92(id);answers <- result{route.ask(ctx,route.sources[id],c),id}')
edit('src.deliver(b.Cid(), b)','src.deliver(b.Cid(),b);json.NewEncoder(trace85).Encode(map[string]any{"in":b.Cid().String(),"slot":n.slot,"conn":s.Conn().ID(),"peer":s.Conn().RemotePeer().String(),"at":time.Now().UnixMicro()})')
(out/'probe.go').write_text(s+Path('research/rounds/r92/paths.go.txt').read_text())
(out/'overlay.json').write_text(json.dumps({'Replace':{str(Path('internal/engine/bitswap.go').resolve()):str(out/'probe.go')}}))
