from pathlib import Path
import json
d=Path('runs/r72')
p=Path('internal/engine/bitswap.go')
s=p.read_text().replace('return n, nil','''go func(){
for {
  total:=0
  for _, src:= range n.sources {
    ctx,cancel:=context.WithTimeout(context.Background(),3*time.Second)
    if n.h.Connect(ctx,src.addr)==nil { total++ }
    cancel()
  }
  println("R72 connected",total,time.Now().UnixMilli())
  time.Sleep(5*time.Second)
}
}()
return n, nil''',1)
(d/'bits.go').write_text(s)
(d/'overlay.json').write_text(json.dumps({'Replace':{str(p.resolve()):str((d/'bits.go').resolve())}}))
s=Path('research/rounds/r70/service.py').read_text().replace('def node(parent):','def node(parent,arm):').replace("work=parent/'demand'","work=parent/arm/'demand'").replace("proc=subprocess.Popen", """if arm=='native':
            import os
            os.environ['R72_NATIVE']='1'
        else:
            import os
            os.environ.pop('R72_NATIVE',None)
        proc=subprocess.Popen""").replace('export LAB_P0=1','export LAB_P0=$((1-${R72_NATIVE:-0}))').replace("child=subprocess.Popen([BIN/'acceleratord'", """if arm=='native':
            yield info,api,None,proc,None
            return
        child=subprocess.Popen([BIN/('connect72' if arm=='connect' else 'acceleratord')""")
assert 'R72_NATIVE' in s
(d/'lab72.py').write_text(s)
s=Path('research/rounds/r70/compare.py').read_text().replace('from service import node','from lab72 import node').replace("prefix='ab-'","prefix='test-'").replace("dir=path","dir=Path.cwd()").replace('node(d) as (other,*_):',"""node(d,'native') as (native,*_),node(d,'control') as (other,*_),node(d,'connect') as (conn,*_):
        time.sleep(5)""").replace("control=other","native=native['peers'],connect=conn['peers'],control=other").replace("for name,cfg in [('warm',info),('control',other)]:","""arms=[('native',native),('warm',info),('control',other),('connect',conn)]
                    k=len(seen)%4
                    for name,cfg in arms[k:]+arms[:k]:""").replace('Executor(24)','Executor(64)')
(d/'test72.py').write_text(s)
