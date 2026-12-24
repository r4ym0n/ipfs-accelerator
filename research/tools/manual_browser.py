"""One interactive VM desktop, served on a private Unix socket for the SSH session."""
import asyncio, fcntl, os, signal, subprocess, tempfile, pwd
from pathlib import Path
from aiohttp import web, WSMsgType

ROOT=Path(__file__).resolve().parents[1]
BASE=ROOT/'.desktop'
WEB=BASE/'web/usr/share/novnc'
SOCK=BASE/'view.sock'
ADDR='127.0.0.1:6080'
os.umask(0o077)

@web.middleware
async def local(req,handler):
    if req.host!=ADDR:raise web.HTTPForbidden()
    if req.headers.get('Sec-Fetch-Site')=='cross-site':raise web.HTTPForbidden()
    if req.headers.get('Origin','http://'+ADDR)!='http://'+ADDR:raise web.HTTPForbidden()
    return await handler(req)

async def index(req):
    return web.Response(content_type='text/html',headers={'Cache-Control':'no-store','X-Frame-Options':'DENY','Content-Security-Policy':"default-src 'self'; connect-src ws://127.0.0.1:6080; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; frame-ancestors 'none'"},text="""<!doctype html>
<meta charset=utf-8><title>VM 211 · Firefox</title>
<style>html,body,#screen{margin:0;width:100%;height:100%;background:#171920;color:white;font:16px system-ui}#status{position:fixed;left:20px;top:18px}</style>
<div id="screen"></div><div id="status">正在连接 VM 浏览器…</div>
<script type="module">
/**source: 用户要求人工浏览, summary: 仅显示远端桌面并传递键鼠操作**/
import RFB from './core/rfb.js';
const msg=document.getElementById('status');
const r=new RFB(document.getElementById('screen'),'ws://127.0.0.1:6080/view');
r.scaleViewport=true;
r.addEventListener('connect',()=>msg.hidden=true);
r.addEventListener('disconnect',()=>{msg.hidden=false;msg.textContent='已断开。若终端仍在运行，请刷新页面。'});
</script>""")

async def bridge(req):
    if req.headers.get('Origin')!='http://'+ADDR:raise web.HTTPForbidden()
    if req.app['busy'].locked():raise web.HTTPConflict()
    async with req.app['busy']:
        ws=web.WebSocketResponse(protocols=['binary'],compress=False,heartbeat=25)
        await ws.prepare(req)
        rd,wr=await asyncio.open_unix_connection(req.app['vnc'])
        async def send():
            while data:=await rd.read(65536):
                await ws.send_bytes(data)
        async def recv():
            async for m in ws:
                if m.type!=WSMsgType.BINARY:break
                wr.write(m.data)
                await wr.drain()
        tasks=[asyncio.create_task(f()) for f in (send,recv)]
        try:await asyncio.wait(tasks,return_when=asyncio.FIRST_COMPLETED)
        finally:
            for t in tasks:t.cancel()
            await asyncio.gather(*tasks,return_exceptions=True)
            wr.close()
            await ws.close()
        return ws

async def run():
    lock=(BASE/'session.lock').open('a')
    try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    except BlockingIOError:raise SystemExit('已有浏览器会话。')
    stopped=asyncio.Event()
    for sig in (signal.SIGHUP,signal.SIGTERM,signal.SIGINT):
        asyncio.get_running_loop().add_signal_handler(sig,stopped.set)
    with tempfile.TemporaryDirectory(prefix='manual-browser-',dir='/dev/shm') as tmp:
        vnc=Path(tmp)/'rfb.sock'
        home=Path(tmp)/'home'
        home.mkdir()
        children=[]
        runner=None
        env={'HOME':str(home),'PATH':'/usr/bin:/bin','LANG':'C.UTF-8','MOZ_ENABLE_WAYLAND':'0','XDG_RUNTIME_DIR':tmp}
        def start(*args,**kwargs):
            p=subprocess.Popen(args,env=env,cwd=home,stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,start_new_session=True,**kwargs)
            children.append(p)
            return p
        try:
            r,w=os.pipe()
            x=start('Xtigervnc','-displayfd',str(w),'-nolisten','tcp','-localhost','-rfbport','-1','-rfbunixpath',str(vnc),'-SecurityTypes','None','-SendCutText=0','-AcceptCutText=0','-geometry','1440x900','-depth','24','-noreset',pass_fds=(w,))
            os.close(w)
            with os.fdopen(r) as pipe:
                display=await asyncio.wait_for(asyncio.to_thread(pipe.readline),8)
            if not display.strip().isdigit() or not vnc.is_socket():raise RuntimeError('X server unavailable')
            env['DISPLAY']=':'+display.strip()
            for op in ('+si:localuser:'+pwd.getpwuid(os.getuid()).pw_name,'-local:','-'):
                subprocess.run(['xhost',op],env=env,check=True,stdout=subprocess.DEVNULL)
            start('fluxbox','-no-slit','-no-toolbar')
            profile=home/'profile'
            profile.mkdir()
            firefox=next((ROOT/'.browser-cache').glob('firefox-*/firefox/firefox'))
            start(firefox,'-no-remote','-profile',str(profile),'-private-window','about:blank')
            await asyncio.sleep(2)
            if any(p.poll()!=None for p in children):raise RuntimeError('Desktop startup failed')
            app=web.Application(middlewares=[local])
            app['busy']=asyncio.Lock()
            app['vnc']=vnc
            app.router.add_get('/',index)
            app.router.add_get('/view',bridge)
            for folder in ('core','vendor'):app.router.add_static('/'+folder+'/',WEB/folder)
            runner=web.AppRunner(app,access_log=None,shutdown_timeout=2)
            await runner.setup()
            SOCK.unlink(missing_ok=True)
            await web.UnixSite(runner,str(SOCK)).start()
            print('Firefox 就绪，请在本机打开 http://127.0.0.1:6080/ 。Ctrl+C 结束并清理。',flush=True)
            while not stopped.is_set() and all(p.poll()==None for p in children):
                try:await asyncio.wait_for(stopped.wait(),1)
                except asyncio.TimeoutError:pass
        finally:
            if runner:await runner.cleanup()
            SOCK.unlink(missing_ok=True)
            for p in reversed(children):
                try:os.killpg(p.pid,signal.SIGTERM)
                except ProcessLookupError:pass
            for p in children:
                try:p.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    try:os.killpg(p.pid,signal.SIGKILL)
                    except ProcessLookupError:pass
                    p.wait()
if __name__=='__main__':asyncio.run(run())
