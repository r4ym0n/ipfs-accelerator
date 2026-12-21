"""Build an isolated alternate scheduler from the same validation/publish path."""
from pathlib import Path
import json
root=Path('runs/r184').resolve()
file=Path('internal/engine/bitswap.go').resolve()
s=file.read_text()
method=s[s.index('func (n *Network) Fetch('):]
assert method.rstrip().endswith('return ordered, winner, err\n}')
a=method.index('for start := 0;')
b=method.index('if x.err != nil',a)
end=method.index('todo = next',b)
v=method[:a].replace(' Fetch(', ' FetchWindow(')+'''type response struct {
    c cid.Cid
    r result
    err error
}
ready:=make(chan response,4)
sent:=0
start:=func(){
    c:=todo[sent]
    sent++
    go func(){r,e:=n.block(ctx,c);ready<-response{c,r,e}}()
}
for sent<min(4,len(todo)){start()}
for range todo{
    x:=<-ready
'''+method[b:end].rstrip().removesuffix('}').rstrip().removesuffix('}')+'''
    if sent<len(todo) && ctx.Err()==nil{start()} else if ctx.Err()!=nil{return nil,"",ctx.Err()}
}
'''+method[end:]
v=v.replace('todo := []cid.Cid{root}','ctx,cancel:=context.WithCancel(ctx);defer cancel();todo := []cid.Cid{root}')
(root/'variant.go').write_text(s+'\n'+v)
(root/'overlay.json').write_text(json.dumps({'Replace':{str(file):str(root/'variant.go')}}))
