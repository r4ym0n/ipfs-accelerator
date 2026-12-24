from pathlib import Path
dst=Path('research/rounds/r116')
s=Path('research/rounds/r115/httpsleg.py').read_text()
s=s.replace('lock=threading.Lock()',"""MORE={'m.rapidlaunch.io','metadata.levitatingbananatree.xyz','fast-ipfs.com','api.vortexdeployer.com','meta.sdfgsdfsdf.uk'}
MORE_IMAGE=MORE|{'edge.uxento.io'}
lock=threading.Lock()""")
s=s.replace("target(r['ref'],META)", "target(r['ref'],META|MORE if a=='race' else META)").replace('target(im,IMAGE)',"target(im,IMAGE|MORE_IMAGE if a=='race' else IMAGE)")
s=s.replace("b=get(u,1<<20,a=='race',t+10)","""try:b=get(u,1<<20,a=='race',t+10)
        except ValueError as err:
            if a!='race' or str(err)!='404' or u.hostname!='j7m.io' or elapsed()>1500:raise
            x['retry404']=True
            time.sleep(.25)
            b=get(u,1<<20,True,t+10)""")
(dst/'httpsleg.py').write_text(s)
s=Path('research/rounds/r115/run.py').read_text()
s=s[:s.index('        ready=')]+s[s.index('        seen=set()'):]
s=s.replace("(race,io,gw,r,log)","(reader.user,'race',gw['pool'],r,log,True)")
(dst/'vm.py').write_text(s)
