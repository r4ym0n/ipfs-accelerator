import re,sys,time,asyncio,json,os,tempfile,concurrent.futures as cf,threading,collections
from pathlib import Path
from board77 import subscription,FixedEndpoint,extract
import chain,reader,service
def fields(b):
 i=0
 def var():
  nonlocal i
  x=0
  for s in range(0,70,7):
   if i>=len(b):raise ValueError
   v=b[i];i+=1;x|=(v&127)<<s
   if v<128:return x
  raise ValueError
 out=[]
 while i<len(b):
  k=var();n=k>>3;w=k&7
  if not (0<n<2**29):raise ValueError
  if w==0:x=var()
  elif w in (1,2,5):
   l=var() if w==2 else (8 if w==1 else 4)
   if l>len(b)-i:raise ValueError
   x=b[i:i+l];i+=l
  else:raise ValueError
  out.append((n,w,x))
 return out
M=re.compile(rb'[1-9A-HJ-NP-Za-km-z]{32,44}')
C=re.compile(rb'(?:/ipfs/|ipfs://)(Qm[1-9A-HJ-NP-Za-km-z]{44}|baf[a-z2-7]{56})')
def children(b,*path):
 xs=[b]
 for n in path:xs=[x for v in xs for k,w,x in fields(v) if k==n and w==2]
 return xs

def bindings(b):
 if not 0<len(b)<=65536:return
 for path in [(5,8,10),(5,7,1,1,1,1)]:
  for obj in children(b,*path):
   mm=children(obj,1,2);images=children(obj,5)
   if len(mm)!=1 or not M.fullmatch(mm[0]) or len(images)!=1:continue
   m=C.search(images[0])
   if not m or m.end()!=len(images[0]) and images[0][m.end():m.end()+1] not in (b'?',b'#'):continue
   yield mm[0].decode(),m[1].decode(),'.'.join(map(str,path))

async def feed(log):
 counts=collections.Counter()
 try:
  async with FixedEndpoint('wss://stream-web.pump.fun/stream',proxy=None,open_timeout=10,max_size=8<<20) as ws:
   await ws.send(subscription())
   async for raw in ws:
    t=time.time()
    counts['frames']+=1
    if counts['frames']==1:
     log(kind='snapshot',t0=t);continue
    if not isinstance(raw,bytes):continue
    ms,cs=extract(raw)
    if len(ms)==len(cs)==1:log(kind='old',token=next(iter(ms)),image=next(iter(cs)),t0=t)
    try:
     for mint,c,path in bindings(raw):
      if service.root(c)==c:log(kind='new',token=mint,image=c,t0=t,path=path)
    except ValueError:counts['errors']+=1
 except Exception as e:log(kind='error',error=type(e).__name__)
 finally:log(kind='summary',counts=dict(counts))
async def collect(log,gw,pool):
 seen=set()
 def emit(**x):
  if 'token' not in x:log(kind='sub',**x);return
  if x['token'] in seen:return
  seen.add(x['token']);log(kind='chain',**x)
  if x['meta']:pool.submit(reader.user,'control',gw,x,log,True)
 chain.emit=emit
 task=asyncio.create_task(feed(log))
 try:
  await asyncio.sleep(4)
  await chain.run(95,'api.mainnet.solana.com')
  await asyncio.sleep(5)
 finally:
  task.cancel()
  await asyncio.gather(task,return_exceptions=True)
def main():
 os.umask(0o077)
 d=Path(tempfile.mkdtemp(dir=Path.cwd(),prefix='live-'))
 print(d,flush=True)
 lock=threading.Lock()
 with (d/'events.jsonl').open('x') as out,service.node(d) as (info,*_):
  def log(**r):
   with lock:print(json.dumps(dict(at=time.time(),**r)),file=out,flush=True)
  log(kind='start',peers=info['peers'])
  with cf.ThreadPoolExecutor(16) as pool:asyncio.run(collect(log,'http://'+info['gateway'],pool))
  log(kind='end')
if __name__=='__main__':main()

