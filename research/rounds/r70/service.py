"""Loopback-only lab service. One isolated Kubo and accelerator per side."""
import asyncio,contextlib,http.client,json,logging,os,queue,re,shutil,signal,socket,subprocess,sys,threading,time
from pathlib import Path
HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parents[3]/'services/fetchd/src'))
import fetchd as f
import websockets
BIN=HERE/'bin' if (HERE/'bin').exists() else HERE.parents[3]/'bin'

def root(ref):
    if not isinstance(ref,str) or len(ref)>4096:return ''
    c,tail=f.split_ipfs_ref(ref.split('?',1)[0].split('#',1)[0])
    if not c or tail or len(c)>100 or not f.decode_cid(c):return ''
    return c

class Processor(f.Processor):
    def fetch_metadata(self,cand):
        img=root(super().fetch_metadata(cand))
        if not img:raise ValueError('unsupported image root')
        return 'ipfs://'+img

class Source(f.PumpPortalWSSource):
    async def listen(self):
        async with websockets.connect(self.wss_url,open_timeout=10,max_size=2<<20) as ws:
            await ws.send(json.dumps({'method':'subscribeNewToken'}))
            self.store.incr('feed_connected')
            self.last_error=''
            async for raw in ws:
                now=f.now_ms()
                try:r=json.loads(raw)
                except ValueError:continue
                if not isinstance(r,dict):continue
                e=r['data'] if isinstance(r.get('data'),dict) else r
                mint=e.get('mint') or e.get('token')
                if not isinstance(mint,str) or not re.fullmatch('[1-9A-HJ-NP-Za-km-z]{32,44}',mint) or e.get('txType') not in (None,'create'):continue
                self.store.incr('feed_mints')
                m=root(e.get('uri') or e.get('metadataUri') or e.get('metadata_uri'))
                if not m:continue
                if self.early:self.early.offer(m)
                c=f.Candidate('pumpdev','solana',mint,mint,'',metadata_ref='ipfs://'+m,seen_ms=now)
                f.emit_candidate(self.q,self.store,'pumpdev',c)

def fetch(api,gw,acc,port):
    f.Processor=Processor
    f.PumpPortalWSSource=Source
    sys.argv=['fetchd','--ipfs-api',api,'--ipfs-gateway',gw,'--public-gateway',gw,
        '--accelerator-socket',acc,'--state','state.sqlite','--bind','127.0.0.1','--port',str(port),
        '--early-ws-roots','--no-enable-bsc','--no-enable-robinhood','--no-solana-chord-poll',
        '--pumpportal-ws','wss://pumpdev.io/ws','--queue-size','96','--workers','4',
        '--pin-wait','8','--pin-rescue-wait','2','--race-timeout','7','--retry-fast','1,4','--retry-max','1',
        '--ipfs-fallback-gateways','https://ipfs.filebase.io']
    logging.disable(logging.WARNING)
    f.main()

def stop(p):
    if p.poll() is None:
        p.terminate()
        try:p.wait(8)
        except subprocess.TimeoutExpired:p.kill();p.wait()

def close_node(p):
    if p.poll() is None:
        p.stdin.close()
        try:p.wait(10)
        except subprocess.TimeoutExpired:stop(p)

def guard(work):
    if shutil.disk_usage(work).free<5*(1<<30):raise RuntimeError('disk reserve')
    size=sum(x.stat().st_size for x in work.glob('native-b-blocks/*') if x.is_file())
    if size>6*(1<<30):raise RuntimeError('lab storage cap')

@contextlib.contextmanager
def node(parent):
    work=parent/'demand';work.mkdir(parents=True,exist_ok=True)
    guard(work)
    with contextlib.ExitStack() as stack:
        for path in (work/'lab-put.sock',work/'acc.sock'):
            if path.is_socket():
                with socket.socket(socket.AF_UNIX) as s:
                    if s.connect_ex(str(path))==0:raise RuntimeError('already running')
                path.unlink()
        proc=subprocess.Popen(['sh','-c','export LAB_P0=1 LAB_ROOT_HEADER=1; LAB_RSA="$(openssl genrsa -traditional 2048 2>/dev/null)" || exit 1; export LAB_RSA; exec "$1" native-b','lab',str(BIN/'checknode')],cwd=work,stdin=subprocess.PIPE,stdout=subprocess.PIPE)
        stack.callback(close_node,proc)
        info=json.loads(proc.stdout.readline())
        api='unix://'+str(work/'lab-put.sock')
        acc=str(work/'acc.sock')
        child=subprocess.Popen([BIN/'acceleratord','-socket',acc,'-kubo',api],cwd=work)
        stack.callback(stop,child)
        for _ in range(100):
            if Path(acc).is_socket():break
            time.sleep(.05)
        if not Path(acc).is_socket():raise RuntimeError('no accelerator')
        yield info,api,acc,proc,child

def serve(d,port):
    signal.signal(signal.SIGTERM,lambda *_:sys.exit(0))
    with node(d) as (info,api,acc,proc,child):
        gw='http://'+info['gateway']
        p=subprocess.Popen([sys.executable,__file__,'worker',api,gw,acc,str(port)],cwd=d)
        try:
            for _ in range(60):
                if p.poll() is not None:raise RuntimeError('worker exited')
                try:
                    c=http.client.HTTPConnection('127.0.0.1',port,timeout=2)
                    c.request('GET','/health')
                    if json.loads(c.getresponse().read())['ok']:break
                except OSError:time.sleep(.25)
                finally:c.close()
            else:raise RuntimeError('health')
            path=d/'ready.json'
            path.write_text(json.dumps(dict(gateway=info['gateway'],peers=info['peers'],port=port,pid=os.getpid())))
            print('ready',flush=True)
            while all(x.poll() is None for x in (p,proc,child)):
                guard(d/'demand')
                time.sleep(4)
            raise RuntimeError('component exited')
        finally:
            (d/'ready.json').unlink(missing_ok=True)
            stop(p)
if __name__=='__main__':
    os.umask(0o077)
    if sys.argv[1]=='worker':fetch(*sys.argv[2:])
    else:serve(Path(sys.argv[1]).resolve(),int(sys.argv[2]))
