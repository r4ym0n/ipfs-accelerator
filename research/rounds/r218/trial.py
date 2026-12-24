import os,sys,json,time,tempfile,subprocess,http.client,socket,concurrent.futures as cf,statistics
ids=open('ids').read().split()
assert len(ids)==50
peers=[x.split()[1] for x in open('peers')]
addr=['/dns4/bitswap-v3.pinata.cloud/tcp/443/wss/p2p/'+peers[0],'/ip4/64.185.235.178/tcp/4001/p2p/12D3KooWN6PXAsNdSXW9VXzisetGWuKuZ9c9gMNg84SsRvLg55SQ','/ip4/47.88.10.178/tcp/4001/p2p/'+peers[3],'/ip4/47.242.200.4/tcp/4001/p2p/'+peers[4],'/dns4/bitswap.pinata.cloud/tcp/443/wss/p2p/'+peers[6]]
class Conn(http.client.HTTPConnection):
    def connect(self):
        self.sock=socket.socket(socket.AF_UNIX)
        self.sock.settimeout(9)
        self.sock.connect(self.path)
def trial(label,group,batch):
    with tempfile.TemporaryDirectory() as tmp,open(label+'.log','x') as out:
        # Read the engine's verified fetch result only. No local storage endpoint.
        api='unix://'+tmp+'/absent.sock'
        sock=tmp+'/read.sock'
        p=subprocess.Popen(['./acceleratord','-peers',','.join(addr[i] for i in group),'-socket',sock,'-kubo',api],env=dict(os.environ,ENABLE_DAG_BATCH=str(batch)),stdout=out,stderr=subprocess.STDOUT)
        try:
            time.sleep(7)
            assert p.poll() is None
            def read(c):
                h=Conn('localhost'); h.path=sock
                try:
                    h.request('POST','/v1/warm',json.dumps(dict(CID=c,API=api,Limit=4<<20)))
                    r=h.getresponse(); body=r.read(); assert r.status in (502,200), (r.status,body[:50])
                finally:h.close()
            with cf.ThreadPoolExecutor(2) as pool:
                jobs=[]
                for c in ids:
                    jobs.append(pool.submit(read,c))
                    time.sleep(.15)
                for j in jobs:j.result()
        finally:
            p.terminate()
            p.wait(12)
    rows=[json.loads(l) for l in open(label+'.log') if '"bitswap_writeback"' in l]
    print(label,len(rows),flush=True); assert len(rows)==50; ok=[r['fetch_ms'] for r in rows if r['verified']]
    print(label,len(rows),len(ok),sum(t<=1000 for t in ok),sum(t<=5000 for t in ok),statistics.median(ok) if ok else '-',flush=True)
with cf.ThreadPoolExecutor(3) as pool:
    list(pool.map(lambda i:trial('s'+str(i),[i],0),range(5)))
for label,group,b in [('two',[0,1],0),('three',[0,1,3],0),('five',range(5),0),('batch',[0,1],1)]:
    trial(label,group,b)
