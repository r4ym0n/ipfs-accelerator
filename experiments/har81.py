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
board=list(socketdata(next(e for e in es if host(e)=='stream-web.pump.fun')))
def children(b,*path):
 xs=[b]
 for n in path:xs=[x for v in xs for k,w,x in fields(v) if k==n and w==2]
 return xs

def q(xs):
 a=sorted(round(v*1000,2) for v in xs)
 return (len(a),sum(x<0 for x in a),[a[0],round(statistics.median(a),2),a[math.ceil(.95*len(a))-1],a[-1]] if a else [])
subs={};msgs={};raws=[];typed=collections.Counter();payload=collections.Counter();flags=collections.Counter()
def walk(x):
 if isinstance(x,dict):
  for k,v in x.items():
   if re.search(r'image|logo|metadata|thumbnail|icon|cid|ipfs',k,re.I):flags['field']+=1
   walk(v)
 elif isinstance(x,list):
  for v in x:walk(v)
for e in es:
 if not host(e).endswith('.nats.realtime.pump.fun'):continue
 buf=b'';cnt=collections.Counter()
 for r in e['_webSocketMessages']:
  d=base64.b64decode(r['data']) if r['opcode']==2 else r['data'].encode()
  if r['type']=='send':
   for s in re.findall(rb'(?:^|\r\n)SUB ([^ ]+) ',d):
    cnt['sub']+=1
    k=s.split(b'.')[-1]
    if s.startswith(b'unifiedTradeEvent.') and M.fullmatch(k):subs.setdefault(k,r['time'])
    if s.startswith((b'coinImageUpdated',b'advancedNewCoinCreated')):cnt['old_sub']+=1
   continue
  cnt['rx']+=1;buf+=d
  while b'\r\n' in buf:
   line,body=buf.split(b'\r\n',1)
   parts=line.split()
   if not parts or parts[0] not in (b'MSG',b'HMSG'):
    buf=body;continue
   size=int(parts[-1]);n=int(parts[-2]) if parts[0]==b'HMSG' else 0
   if len(body)<size+2:break
   assert body[size:size+2]==b'\r\n'
   p=body[n:size];buf=body[size+2:]
   cnt['msgs']+=1;raws.append(p)
   try:
    o=json.loads(p)
    if isinstance(o,str):o=json.loads(o);cnt['double']+=1
   except ValueError:cnt['opaque']+=1;continue
   if not isinstance(o,dict):cnt['other']+=1;continue
   cnt['object']+=1;walk(o)
   if parts[1].startswith(b'unifiedTradeEvent.'):
    k=o.get('mint','').encode()
    cnt['subject_mint']+=parts[1].split(b'.')[-1]==k
    cnt['matching_prior_sub']+=k in subs and subs[k]<=r['time']
    msgs.setdefault(k,r['time'])
   elif parts[1].startswith(b'multichain.trade.'):cnt['multichain_trade']+=1
   else:cnt['other_topic']+=1
 print(host(e),dict(cnt),'leftover',len(buf))
print('json image-like keys',flags['field'],'ipfs refs',sum(bool(C.search(p)) for p in raws),'bare CID',sum(bool(re.search(rb'Qm[1-9A-HJ-NP-Za-km-z]{44}|baf[a-z2-7]{56}',p)) for p in raws))
print('subscription mints',len(subs),'traded',len(msgs),'sub->msg',q(msgs[k]-subs[k] for k in subs.keys()&msgs.keys()))
snap={};refs={};pairs={};seen={};shape=collections.Counter();frames=0
for idx,(t,b) in enumerate(board):
 if idx and C.search(b):frames+=1
 for path in ((5,6,1,1),(5,7,1,1,1,1),(5,8,10)):
  for v in children(b,*path):
   mm=children(v,1,2);ii=children(v,5)
   if len(mm)!=1:continue
   k=mm[0]
   if idx==0:snap[k]=t
   if not M.fullmatch(k):continue
   seen.setdefault(k,t)
   if len(ii)!=1:continue
   ref=ii[0];c=C.search(ref)
   if not idx:continue
   shape[path,'ipfs' if c else 'http' if ref.startswith(b'http') else 'other']+=1
   if ref.startswith((b'http',b'ipfs://')):refs.setdefault(k,t)
   if c:pairs.setdefault(k,(t,c[1]))
print('board frames',len(board),'delta IPFS frames',frames,'shape',shape,'snapshot',len(snap))
print('all sub addresses previously on board',sum(k in seen and seen[k]<=t for k,t in subs.items()),'snapshot',len(subs.keys()&snap.keys()))
for name,cohort in [('ref',refs),('ipfs',{k:t for k,(t,c) in pairs.items()})]:
 ks=cohort.keys()-snap.keys()
 print(name,'distinct',len(cohort),'outside snap',len(ks),'sub - board',q(subs[k]-cohort[k] for k in ks&subs.keys()),'msg - board',q(msgs[k]-cohort[k] for k in ks&msgs.keys()))
print('board matched cids in NATS',sum(any(c in p for p in raws) for t,c in pairs.values()))

fp=collections.Counter()
for p in raws:
 v=json.loads(p)
 if isinstance(v,str):v=json.loads(v)
 if re.search(rb'Qm[1-9A-HJ-NP-Za-km-z]{44}|baf[a-z2-7]{56}',p):
  fp['tx only' if re.search(r'Qm[1-9A-HJ-NP-Za-km-z]{44}|baf[a-z2-7]{56}',str(v.get('tx',''))) else 'other']+=1
print('bare-pattern source',dict(fp))
print('subscriptions predating snapshot in snapshot cohort',sum(subs[k]<snap[k] for k in subs.keys()&snap.keys()))
print('all non-snapshot mint sub-first-detail',q(subs[k]-seen[k] for k in subs.keys()-snap.keys() if k in seen))
print('all IPFS delta incl non-Solana',len({(m,C.search(v)[1]) for _,b in board[1:] for path in ((5,8,10),(5,7,1,1,1,1)) for obj in children(b,*path) for m in children(obj,1,2) for v in children(obj,5) if C.search(v)}))
print('latencies: n, negative, min/median/p95/max ms')
if '--rows' in sys.argv:
 out=[]
 for k,t in sorted(refs.items(),key=lambda kv:kv[1]):
  if k not in snap:
   out.append([k[:5].decode()+'…'+k[-4:].decode(),'IPFS' if k in pairs else 'HTTP',round((t-board[0][0])*1000),round((subs[k]-t)*1000,2) if k in subs else None,round((msgs[k]-t)*1000,2) if k in msgs else None])
 print('ROWS',json.dumps(out))
if '--hk' in sys.argv:
 import pathlib
 hk={k.encode():(c.encode(),t/1000,meta.encode()) for k,c,t,meta in json.loads(pathlib.Path(sys.argv[sys.argv.index('--hk')+1]).read_text())}
 start,end=board[0][0],board[-1][0]
 active={k for k,(c,t,m) in hk.items() if start<=t<=end}
 print('HK buffered cohort / exact / exact in board / exact ipfs',len(hk),len(active),len(active&seen.keys()),len(active&pairs.keys()))
 for sample in [pairs.keys()&hk.keys(),active&pairs.keys()]:
  print('sample',len(sample),'correct',sum(pairs[k][1]==hk[k][0] for k in sample),'metadata in NATS',sum(any(hk[k][2] in p for p in raws) for k in sample))
  print('board - HK ms',q(pairs[k][0]-hk[k][1] for k in sample),'trade - HK',q(msgs[k]-hk[k][1] for k in sample if k in msgs))
  print('old heuristic',sum(any(len(set(re.findall(rb'\x12[\x20-\x2c]([1-9A-HJ-NP-Za-km-z]{32,44})',b)))==1 and k in b and pairs[k][1] in b for t,b in board[1:]) for k in sample))
 print('batch',sum(abs(subs[k]-start-15.198)<.002 for k in refs if k in subs))

unified=next(e for e in es if host(e).startswith('unified-prod.nats.'))
times=[t for t,b in socketdata(unified) if b.startswith(b'MSG ')]
print('gaps',q(y-x for x,y in zip(times,times[1:])))
print('sub to first trade ipfs',q(msgs[k]-subs[k] for k in pairs if k in msgs and k in subs))
