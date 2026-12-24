from pathlib import Path
s=Path('research/rounds/r119/httpsleg.py').read_text()
s=s.replace('def get(u,limit,reuse,end):','''import concurrent.futures as cf
predict={'j7m.io':'axiom-sol-v2.sfo3.cdn.digitaloceanspaces.com','meta.uxento.io':'edge.uxento.io'}
tls_pool=cf.ThreadPoolExecutor(2)
def open_image(host):
    conn=TLS(host,timeout=2)
    try:
        conn.connect()
        return conn
    except Exception:
        conn.close()
        return None
def discard(f):
    if not f.cancelled() and f.result():f.result().close()
def get(u,limit,reuse,end,prepared=None):''')
s=s.replace("if u.hostname in blocked:raise ValueError('blocked')","""if u.hostname in blocked:
            if prepared:prepared.close()
            raise ValueError('blocked')""")
s=s.replace('    for attempt in range(2):','''    if prepared:
        if c:c.close()
        c=prepared
    for attempt in range(2):''')
s=s.replace("if left<=0:raise TimeoutError()","""if left<=0:
            if c:c.close()
            raise TimeoutError()""")
s=s.replace("    t=r['t0']","    future=None\n    t=r['t0']")
s=s.replace("        try:b=get", """        predicted=predict.get(u.hostname)
        if a=='race' and predicted:
            with lock:
                if predicted not in blocked and ('race',predicted) not in idle:
                    future=tls_pool.submit(open_image,predicted)
                    x['tls_started']=True
        try:b=get""")
s=s.replace("            data=get(u,5<<20,True,t+10)","""            ready=None
            if future and u.hostname==predicted:
                x['tls_match']=True
                try:ready=future.result(timeout=min(.15,max(0,t+10-time.time())))
                except cf.TimeoutError:pass
                else:
                    future=None
                    x['tls_used']=bool(ready)
            data=get(u,5<<20,True,t+10,ready)""")
s=s.replace('    finally:log(**x)','''    finally:
        if future:future.add_done_callback(discard)
        log(**x)''')
Path('research/rounds/r121/httpsleg.py').write_text(s)
