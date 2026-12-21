"""Build a separate measurement binary via a Go overlay. Never replace the service."""
from pathlib import Path
import json
src=Path('internal/engine/bitswap.go').resolve()
out=Path('runs/r85').resolve()
out.mkdir(exist_ok=True,parents=True)
s=src.read_text()
def sub(a,b):
    global s
    assert s.count(a)==1,a
    s=s.replace(a,b)
sub('"os/exec"', '"os/exec"; "os"; "encoding/json"; "sync/atomic"')
sub('ch := make(chan blocks.Block, 1)', '''started:=time.Now()
    status:="connect"
    defer func(){
        if ctx.Err()!=nil && status!="block" && status!="dont_have" {status=ctx.Err().Error()}
        trace85.Encode(map[string]any{"cid":c.String(),"peer":s.addr.ID.String(),"result":status,"at":started.UnixMicro(),"us":time.Since(started).Microseconds(),"attempt":ctx.Value(key85{})})
    }()
    ch := make(chan blocks.Block, 1)'''.replace('trace85.Encode','json.NewEncoder(trace85).Encode'))
sub('st, e := n.h.NewStream','status="stream";st, e := n.h.NewStream')
sub('if m.ToNetV1','status="write";if m.ToNetV1')
sub('st.CloseWrite()', 'st.CloseWrite();status="waiting"')
sub('case b := <-ch:', 'case b := <-ch: if b==nil {status="dont_have"} else {status="block"}')
sub('func (n *Network) block(ctx context.Context, c cid.Cid) (result, error) {','''type key85 struct{}
var trace85 = func()*os.File{
    f,e:=os.OpenFile("peer.jsonl",os.O_CREATE|os.O_EXCL|os.O_WRONLY,0600)
    if e!=nil {panic(e)}
    return f
}()
var retry85 = func()bool{_,e:=os.Stat("retry85");return e==nil}()
var extra85 atomic.Int32
var miss85=errors.New("no direct peer supplied verified block")
func (n *Network) block(ctx context.Context,c cid.Cid)(result,error){
    for i:=0;;i++{
        r,e:=n.once85(context.WithValue(ctx,key85{},i),c)
        if e!=miss85 || !retry85 || i>=2 || ctx.Err()!=nil || extra85.Add(1)>48 {return r,e}
        wait:=[]time.Duration{150,450}[i]*time.Millisecond
        select {case <-ctx.Done():return result{},ctx.Err();case <-time.After(wait):}
    }
}
func (n *Network) once85(ctx context.Context, c cid.Cid) (result, error) {''')
sub('return result{}, errors.New("no direct peer supplied verified block")','return result{}, miss85')
(out/'probe.go').write_text(s)
(out/'overlay.json').write_text(json.dumps({'Replace':{str(src):str(out/'probe.go')}}))
