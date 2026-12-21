import json,time,sys,tempfile,concurrent.futures as cf
from pathlib import Path
from service import node,f
import reader
d=list(map(json.loads,Path(sys.argv[1]).read_text().splitlines()))
u=next(r for r in d if r['kind']=='user' and not r['ok'] and r.get('image') and r.get('error')=='TimeoutError')
assert len({r['arm'] for r in d if r['kind']=='user' and r['token']==u['token'] and r.get('error')=='TimeoutError'})==3
def check(api,sock,c):
    t=time.time()
    try:
        f.direct_warm(sock,api,c,1<<22,6.5)
        return True,round((time.time()-t)*1000)
    except Exception as ex:return type(ex).__name__,round((time.time()-t)*1000)
with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
    with node(Path(tmp)/'direct') as (i,api,sock,*_):
        print('delay',round(time.time()-u['t0']),'peers',i['peers'],flush=True)
        with cf.ThreadPoolExecutor(2) as pool:
            print('metadata, image direct',list(pool.map(lambda c:check(api,sock,c),[u['meta'],u['image']])),flush=True)
    with node(Path(tmp)/'normal') as (i,*_):
        def log(**x):
            print('normal',i['peers'],x['ok'],x.get('metadata_end'),x.get('logo_end'),x.get('error'),'meta matched',x.get('metadata_sha')==u['metadata_sha'],'image matched',x.get('image')==u['image'])
        reader.user('normal','http://'+i['gateway'],dict(token=u['token'],meta=u['meta'],t0=time.time()),log,True)
