from pathlib import Path
import json
out=Path('runs/r93').resolve()
out.mkdir(exist_ok=True)
s=Path('runs/r92/probe.go').read_text()
i=s.index('func (p *route92) monitor')
j=s.index('func (n *Network) prepare92',i)
s=s[:i]+Path('research/rounds/r93/probe.go.txt').read_text()+s[j:]
s=s.replace('"github.com/libp2p/go-libp2p/p2p/protocol/ping"','')
s=s.replace('"slot": n.slot, "conn": conn','"probe":ctx.Value(probeKey{})!=nil, "slot": n.slot, "conn": conn')
assert '"probe":ctx' in s
(out/'probe.go').write_text(s)
(out/'overlay.json').write_text(json.dumps({'Replace':{str(Path('internal/engine/bitswap.go').resolve()):str(out/'probe.go')}}))
