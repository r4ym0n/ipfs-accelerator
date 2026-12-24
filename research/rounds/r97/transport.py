from pathlib import Path
import json,time,subprocess,tempfile,os,contextlib,sys
import service
target='12D3KooWGtYkBAaqJMJEmywMxaCiNP7LCEFUAFiLEBASe232c2VH'
if sys.argv[1:] == ['prepare']:
    roots=[x['cid'] for x in map(json.loads,Path('runs/r98/index.jsonl').read_text().splitlines()) if target in x['peers']]
    assert len(roots)==6
    Path('runs/r99/transport.py').write_text(Path(__file__).read_text().replace('jobs='+'[]','jobs='+repr(roots)))
    sys.exit()
jobs=[]
assert len(jobs)==6
os.umask(0o077)
with contextlib.ExitStack() as stack:
    d=Path(tempfile.mkdtemp(prefix='fb-',dir=Path.cwd()))
    print(d,flush=True)
    info,api,*_=stack.enter_context(service.node(d))
    ports={}
    for mode,proto in [('wss','tcp/443/wss'),('tcp','tcp/4001'),('quic','udp/4001/quic-v1')]:
        work=d/mode
        work.mkdir()
        sock=str(work/'a.sock')
        addr='/dns4/bitswap.filebase.io/'+proto+'/p2p/'+target
        p=subprocess.Popen(['/opt/lab92/acceleratord','-peers',addr,'-socket',sock,'-kubo',api],cwd=work)
        stack.callback(service.stop,p)
        ports[mode]=sock
    time.sleep(2)
    out=stack.enter_context((d/'events.jsonl').open('x'))
    for i,c in enumerate(jobs):
        keys=list(ports)
        for m in keys[i%3:]+keys[:i%3]:
            t=time.monotonic()
            try:
                a=service.f.direct_warm(ports[m],api,c,4<<20,6.5)
                status='ok' if a.winner=='direct:'+target else 'unexpected'
            except Exception as e:status=type(e).__name__
            print(json.dumps(dict(cid=c,mode=m,status=status,ms=round(1000*(time.monotonic()-t)))),file=out,flush=True)
