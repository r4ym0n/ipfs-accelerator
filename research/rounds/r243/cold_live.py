import http.client,json,os,subprocess,sys,time
sys.path.insert(0,'services/fetchd/src');sys.path.insert(0,'services/field');sys.path.insert(0,'research/rounds/r128');sys.path.insert(0,'research/rounds/r129')
import fetchd,ads
KEY='1220ae620d142f6f797f8a4e3d1b3892b01fcbbfe5f0c84120534222bd22c5ba2c7f'
META='bafybeifomigril3ppf7yutr5dm4jfma7zo76l4giieqfgqrcxurmlormp4'
IMAGE='QmVTTp8rzyf89iL96jA3g5drRc3u9xeLB46rWCWKx6219D'
def trial(port):
 name=f'r243-live-{port}';sock=f'/tmp/r243-live-{port}.sock';api=f'http://127.0.0.1:{port}'
 subprocess.run(['docker','rm','-f',name],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
 subprocess.run(['docker','run','-d','--rm','--name',name,'-p',f'127.0.0.1:{port}:5001','ipfs/kubo:v0.39.0'],check=True,stdout=subprocess.DEVNULL)
 proc=None
 try:
  import urllib.request
  for _ in range(100):
   try:urllib.request.urlopen(urllib.request.Request(api+'/api/v0/id',data=b''),timeout=.4).read();break
   except Exception:time.sleep(.1)
  proc=subprocess.Popen(['bin/acceleratord','-socket',sock,'-kubo',api],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
  for _ in range(100):
   if os.path.exists(sock):break
   time.sleep(.05)
  time.sleep(2)
  os.environ['IPFS_API']=api;os.environ['ACCELERATOR_SOCKET']=sock
  ads.stats.clear()
  def send(*args,**kwargs):
   try:
    result=fetchd.direct_warm(*args,**kwargs)
    ads.stats['image_task_warmed']+=1
    return result
   except Exception:
    ads.stats['image_task_failed']+=1
    raise
  hints=fetchd.EarlyRoots(sock,api,send=send,source='ipni')
  class DirectIntake:
   def admit(self,kind,cid):
    meta=kind==fetchd.KIND_METADATA
    if hints.offer('ipfs://'+cid,meta=meta):
     ads.stats['meta_task_offered' if meta else 'image_task_offered']+=1
  intake=DirectIntake();h=http.client.HTTPSConnection('gateway-v3.pinata.cloud',timeout=4)
  t0=time.monotonic();ads.one(h,KEY,intake);one_ms=(time.monotonic()-t0)*1000
  meta_at=image_at=None
  while time.monotonic()-t0<4 and (meta_at is None or image_at is None):
   if meta_at is None and fetchd.ipfs_block_size(api,META) is not None:meta_at=(time.monotonic()-t0)*1000
   if image_at is None and fetchd.ipfs_block_size(api,IMAGE) is not None:image_at=(time.monotonic()-t0)*1000
   time.sleep(.005)
  while time.monotonic()-t0<4 and not ads.stats['image_task_warmed']:
   time.sleep(.01)
  h.close()
  return dict(port=port,one_ms=round(one_ms,2),meta_ready_ms=None if meta_at is None else round(meta_at,2),image_ready_ms=None if image_at is None else round(image_at,2),stats=dict(ads.stats))
 finally:
  if proc:
   proc.terminate()
   try:proc.wait(timeout=2)
   except subprocess.TimeoutExpired:proc.kill()
  subprocess.run(['docker','rm','-f',name],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
  try:os.unlink(sock)
  except FileNotFoundError:pass
print(json.dumps([trial(45110),trial(45111)],indent=2,sort_keys=True))
