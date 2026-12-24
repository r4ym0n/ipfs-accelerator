import json
from pathlib import Path
d=Path('runs/r108').resolve()
(d/'overlay.json').write_text(json.dumps({'Replace':{str(Path('research/experiments/probe/dht.go').resolve()):str(Path('research/rounds/r108/dht.go.txt').resolve())}}))
s=Path('research/rounds/r97/run.py').read_text().replace('import service,chain,reader','import service,chain,reader,subprocess')
s=s.replace("        for a in arms:",'''        report=stack.enter_context((d/'routing.jsonl').open('x'))
        proc=subprocess.Popen(['sh','-c','LAB_RSA="$(openssl genrsa -traditional 2048 2>/dev/null)" || exit 1;export LAB_RSA;exec ./probe dht'],stdin=subprocess.PIPE,stdout=report)
        stack.callback(service.stop,proc)
        triggered=set()
        for a in arms:''')
s=s.replace('        time.sleep(5)', '''        time.sleep(10)''')
s=s.replace('            if not r[\'meta\']:return []',"""            if not r['meta']:return []
            if len(triggered)<12 and r['meta'] not in triggered and proc.poll() is None:
                triggered.add(r['meta'])
                proc.stdin.write((json.dumps(dict(root=r['meta'],at=round(r['t0']*1e6)))+'\\n').encode())
                proc.stdin.flush()""")
s=s.replace('    print(mode,len(seen)', '''        proc.stdin.close()
        proc.wait(timeout=55)
    print(mode,len(seen)''')
(d/'live.py').write_text(s)
