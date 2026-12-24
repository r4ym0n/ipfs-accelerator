import json,base64,collections,statistics,re,datetime,math,sys
from urllib.parse import urlsplit,unquote
es=json.load(open(sys.argv[1]))['log']['entries']
def ts(e):return datetime.datetime.fromisoformat(e['startedDateTime'].replace('Z','+00:00')).timestamp()
def host(e):return urlsplit(e['request']['url']).hostname or ''
def socketdata(e):
 for r in e.get('_webSocketMessages',[]):
  if r['type']=='receive':yield r['time'],base64.b64decode(r['data']) if r.get('opcode')==2 else r['data'].encode()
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
board=list(socketdata(es[-1]))
def children(b,*path):
 xs=[b]
 for n in path:xs=[x for v in xs for k,w,x in fields(v) if k==n and w==2]
 return xs

snap={children(v,1,2)[0] for v in children(board[0][1],5,6,1,1)}
images={}
for t,b in board[1:]:
 for p in [(5,8,10),(5,7,1,1,1,1)]:
  for v in children(b,*p):
   m=children(v,1,2);urls=children(v,5)
   if len(m)!=1 or not M.fullmatch(m[0]) or m[0] in snap or len(urls)!=1:continue
   match=C.search(urls[0])
   if match:images.setdefault(m[0],(t,match[1]))
def rawcid(c):
 if c.startswith(b'Qm'):
  v=0
  for x in c:v=v*58+b'123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz'.index(x)
  return v.to_bytes((v.bit_length()+7)//8,'big')
 return base64.b32decode(c[1:].upper()+b'='*((1-len(c))%8))
nats=[b for e in es if host(e).endswith('.nats.realtime.pump.fun') for t,b in socketdata(e)]
print('cohort',len(images),'distinct image roots',len({c for t,c in images.values()}))
cnt=collections.Counter();lags=[]
for k,(t,c) in images.items():
 digest=rawcid(c)[-32:]
 assert len(digest)==32
 earlier=[b for u,b in board if u<t]
 if any(digest in b or c in b for b in nats):cnt['nats root or binary digest']+=1
 if any(digest in b or c in b for b in earlier):cnt['earlier content any mint']+=1
 if any(k in b and (digest in b or c in b) for b in earlier):cnt['earlier pair']+=1
 if any(digest in b for b in earlier):cnt['earlier digest']+=1
 first=min(u for u,b in board if k in b)
 lags.append(round((t-first)*1000,2))
print('hits',dict(cnt),'mint earlier',sum(x>0 for x in lags),'mint lead ms',sorted(lags))
for e in es:
 if host(e)=='stream-web.pump.fun':
  outbound=[x for x in e['_webSocketMessages'] if x['type']=='send']
  print('outbound',len(outbound),'public board subscription',sum(base64.b64decode(x['data'])==b'\x0a\x14\x0a\x10list/board_new/-\x20\x01' for x in outbound))

for k,(t,c) in images.items():
 if not any(c in b for u,b in board if u<t):continue
 matches=[]
 for idx,(u,b) in enumerate(board):
  if u>=t:continue
  for path in ((5,6,1,1),(5,8,10),(5,7,1,1,1,1)):
   for obj in children(b,*path):
    if any(c in url for url in children(obj,5)):
     matches.append((idx==0,children(obj,1,2)!=[k]))
 print('known-root snapshot,other address',len(matches),collections.Counter(matches))
print('earlier mint only',sum(x>0 for x in lags),'median ms',statistics.median(lags))
