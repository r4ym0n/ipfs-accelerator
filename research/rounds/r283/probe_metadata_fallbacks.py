#!/usr/bin/env python3
import concurrent.futures as cf,json,ssl,time,urllib.error,urllib.parse,urllib.request,threading
from pathlib import Path
import websockets.sync.client

def fetch(lane,url,timeout=8):
 t=time.monotonic()
 try:
  req=urllib.request.Request(url,headers={'User-Agent':'ipfs-accelerator-r283-probe/1'})
  with urllib.request.urlopen(req,timeout=timeout,context=ssl.create_default_context()) as r:
   data=r.read((1<<20)+1)
  return {'lane':lane,'status':r.status,'bytes':len(data),'ms':round((time.monotonic()-t)*1000,2)}
 except urllib.error.HTTPError as e:
  return {'lane':lane,'status':e.code,'ms':round((time.monotonic()-t)*1000,2)}
 except Exception as e:
  return {'lane':lane,'error':type(e).__name__,'ms':round((time.monotonic()-t)*1000,2)}

def probe(c):
 base='https://ipfs.filebase.io/ipfs/'+c
 specs=[
  ('filebase-car',base+'?format=car&dag-scope=all'),
  ('filebase-rawblock',base+'?format=raw'),
  ('filebase-plain',base),
  ('pump-plain','https://pump.mypinata.cloud/ipfs/'+c),
  ('pump-rawblock','https://pump.mypinata.cloud/ipfs/'+c+'?format=raw'),
 ]
 with cf.ThreadPoolExecutor(max_workers=len(specs)) as inner:
  rows=list(inner.map(lambda x: fetch(x[0],x[1]),specs))
 ok=[x for x in rows if x.get('status')==200]
 return {'kind':'probe','metadata_cid':c,'rows':rows,'winner':min(ok,key=lambda x:x['ms']) if ok else None}

def cid_from(uri):
 p=urllib.parse.urlparse(uri or '')
 bits=[x for x in p.path.split('/') if x]
 for i,x in enumerate(bits):
  if x=='ipfs' and i+1<len(bits):return bits[i+1]
 return ''

def main():
 out=Path('runs/r283/metadata-fallback-probe.jsonl');seen=set();end=time.time()+600
 lock=threading.Lock()
 def emit(row):
  with lock:
   with out.open('a') as f:f.write(json.dumps(row,sort_keys=True)+'\n')
 with cf.ThreadPoolExecutor(max_workers=3) as pool:
  futs=[]
  while time.time()<end:
   try:
    with websockets.sync.client.connect('wss://pumpdev.io/ws',open_timeout=8,ping_interval=20,ping_timeout=20,max_size=2<<20) as ws:
     ws.send(json.dumps({'method':'subscribeNewToken'}))
     while time.time()<end:
      try:raw=ws.recv(timeout=max(1,end-time.time()))
      except TimeoutError:break
      try:e=json.loads(raw)
      except ValueError:continue
      d=e.get('data') if isinstance(e.get('data'),dict) else e
      if not isinstance(d,dict) or d.get('txType') not in (None,'create'):continue
      c=cid_from(d.get('uri') or d.get('metadataUri') or d.get('metadata_uri'))
      if not c or c.startswith('bafk') or c in seen:continue
      seen.add(c);emit({'kind':'event','t':time.time(),'metadata_cid':c})
      futs.append(pool.submit(lambda c=c: emit(probe(c))))
   except Exception as e:emit({'kind':'feed_error','error':type(e).__name__,'detail':str(e)[:100]})
  for x in futs:
   x.result()
  emit({'kind':'end','events':len(seen),'probes':len(futs)})
main()
