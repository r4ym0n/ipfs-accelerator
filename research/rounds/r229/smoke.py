"""Local fixture against disposable Kubo and the built Compose image."""
import socket,tempfile,subprocess,os,time,io,json,http.client,sys
from PIL import Image
from fetchd import ipfs_block_put

for port in (21501,21880,21904,21905):
 with socket.socket() as s:
  s.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
  s.bind(('127.0.0.1',port))
api='http://127.0.0.1:21501'
def get(path,method='GET',headers=None,status=200):
 c=http.client.HTTPConnection('127.0.0.1',21904,timeout=15)
 try:
  c.request(method,path,headers=headers or {})
  r=c.getresponse()
  b=r.read()
  assert r.status==status,(path,r.status,b[:80])
  return b,r.headers
 finally:c.close()
def check(mode):
 # Verify the same Unix-socket trigger as the accepted-event path.
 early=ipfs_block_put(api,b'{"name":"early-fixture"}')
 probe="""import os,sys,time,logo_feed
os.environ.update(UNIFIED_SOCKET='/run/acc/unified.sock',LOGO_PREHEAT='1')
f=logo_feed.configured()
assert f.offer(sys.argv[1])
for n in range(120):
 if not f.active:break
 time.sleep(.05)
assert not f.active
"""
 subprocess.run(['sudo','-n','docker','exec','lab229-'+mode,'python','-c',probe,early],check=True)
 assert get('/ipfs_v2/'+early)[1]['X-Accelerator-Flight']=='hit'

 f=io.BytesIO()
 Image.new('RGBA',(640,320),(0,150,200,110)).save(f,'PNG')
 data=f.getvalue()
 image=ipfs_block_put(api,data)
 raw='/ipfs/'+image
 v2='/ipfs_v2/'+image
 meta=json.dumps(dict(name='fixture',image='ipfs://'+image)).encode()
 cid=ipfs_block_put(api,meta)
 b,h=get(('/ipfs_v2/' if mode=='standard' else '/ipfs/')+cid)
 assert b==meta and h['X-Content-Kind']=='metadata',(b,h)
 thumb,h=get(v2)
 with Image.open(io.BytesIO(thumb)) as im:
  im.load()
  assert im.format=='WEBP' and im.size==(240,120)
 assert h['X-Accelerator-Flight'] in ('join','hit'),h
 print(mode,'prefetch',h['X-Accelerator-Flight'],len(thumb))
 b,h2=get(raw)
 if mode=='standard':
  assert b==data and h['ETag']!=h2['ETag']
 else:
  assert b==thumb and h['ETag']==h2['ETag']
 assert get(v2,'HEAD')[1]['Content-Length']==str(len(thumb))
 assert get(v2,headers={'Range':'bytes=1-7'},status=206)[0]==thumb[1:8]
 get(v2,headers={'If-None-Match':h['ETag']},status=304)
 for path in ['/auto/'+image,'/metadata/'+image,'/logo/'+image,'/api/v0/id',v2+'/x',v2+'?x=y']:
  get(path,status=404)
 get(v2,'POST',status=405)
 get('/ipfs_v2/bad',status=400)
 misc=b'ordinary content'
 assert get('/ipfs_v2/'+ipfs_block_put(api,misc))[0]==misc
 f=io.BytesIO()
 Image.new('RGB',(100,150),'blue').save(f,'JPEG')
 unknown=ipfs_block_put(api,f.getvalue())
 b,h=get('/ipfs_v2/'+unknown)
 assert h['X-Content-Kind']=='logo' and Image.open(io.BytesIO(b)).size==(100,150)
 print(mode,'passed')
with tempfile.TemporaryDirectory() as tmp:
 proc=subprocess.Popen([os.path.abspath(os.environ.get('AB_KUBO','runs/r209/ab-kubo'))],cwd=tmp)
 try:
  time.sleep(3)
  assert proc.poll() is None
  for mode in ('standard','aggressive'):
   name='lab229-'+mode
   cmd=['sudo','-n','docker','compose','--env-file','/dev/null','-p','lab229','run','-d','--no-deps','--name',name]
   for item in ['APP_MODE=gateway','ENABLE_FILEBASE_FALLBACK=0','ENABLE_LEAF_FALLBACK=0','ENABLE_UNIXFS_PATHS=0','IPFS_GATEWAY=http://127.0.0.1:21880','IPFS_API='+api,'API_PORT=21905','GATEWAY_PORT=21904','GATEWAY_BIND=127.0.0.1','ENABLE_FEED=0','ENABLE_ADS=0','ENABLE_PINATA=0','IPFS_ACCELERATION_MODE='+mode]:
    cmd+=['-e',item]
   subprocess.run(cmd+['accelerator'],check=True)
   try:
    for _ in range(25):
     time.sleep(.5)
     if not subprocess.run(['sudo','-n','docker','exec',name,'python','health.py'],stderr=subprocess.DEVNULL).returncode:
      break
    else: raise RuntimeError('health check failed')
    check(mode)
    inputs=sys.argv[1:] if mode=='standard' else []
    subprocess.run(['sudo','-n','docker','exec','-e','LAB_STAGED='+os.getenv('LAB_STAGED','0'),'-i',name,'python','-',*inputs],input=__import__('pathlib').Path('research/rounds/r229/observe.py').read_bytes(),check=True)
   finally:
    subprocess.run(['sudo','-n','docker','logs','--tail','15',name])
    subprocess.run(['sudo','-n','docker','rm','-f',name],check=True)
 finally:
  proc.terminate();proc.wait(8)
