import http.client,json,time,hashlib
import fetchd as f
from probe import ids,classify
def fields(b):
 p=0
 while p<len(b):
  t,p=f.read_varint(b,p)
  if t&7==0:v,p=f.read_varint(b,p)
  elif t&7==2:
   n,p=f.read_varint(b,p)
   v=b[p:p+n];p+=n
  else:raise ValueError()
  yield t>>3,v
def details(c,b):
 if f.decode_cid(c)[0]==85: return dict(kind=classify(b),n=len(b))
 root=list(fields(b));props=dict(fields(dict(root)[1]));d=props.get(2,b'')
 return dict(links=len(root)-1,n=props.get(3),inline=len(d),kind=classify(d),type=props.get(1),sha=hashlib.sha256(d).hexdigest())
def main():
 for host in ['gateway-v3.pinata.cloud','ipfs.filebase.io','dweb.link']:
  h=http.client.HTTPSConnection(host,timeout=7)
  for i in [2,4,6,7,1,3,5,8,9]:
   c=ids[i-1]
   x=dict(i=i,host=host)
   t=time.monotonic()
   try:
    h.request('GET','/ipfs/'+c+'?format=raw',headers={'Accept':'application/vnd.ipld.raw','User-Agent':'ipfs-accelerator-lab/0.2'})
    r=h.getresponse();x.update(status=r.status);b=r.read(4194305)
    if r.status==200 and f.verify_block(f.decode_cid(c),b):
     x.update(details(c,b))
   except Exception as e:x.update(error=type(e).__name__);h.close()
   x['ms']=round((time.monotonic()-t)*1000)
   print(json.dumps(x),flush=True)
   if x.get('status') in [403,401,429]:break
   time.sleep(.35)
  h.close()
if __name__=='__main__':main()
