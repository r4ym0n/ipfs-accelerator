"""Correlate fresh browser sessions with an independent chain and Kubo reader."""
import asyncio,sys,subprocess,json
from logo_sources import main,ROOT
import pump_chain,ws_user

async def paired(seconds,log,gw,pool):
    seen=set()
    def emit(**x):
        if 'token' not in x:
            log(kind='subscription',**x)
            return
        if x['token'] in seen:return
        seen.add(x['token'])
        log(kind='chain',**x)
        pool.submit(ws_user.user,'independent',gw,x,log)
    pump_chain.emit=emit
    from pathlib import Path
    run=Path.cwd()
    assert run.parent==ROOT/'runs'
    with subprocess.Popen([ROOT/'.browser-env/bin/python',ROOT/'research/experiments/public_pages.py',run,sys.argv[2],str(seconds-12),*sys.argv[3:]],cwd=ROOT) as browser:
        try:await pump_chain.run(seconds,'api.mainnet.solana.com')
        finally:log(kind='browser_end',code=await asyncio.to_thread(browser.wait))
if __name__=='__main__':main(int(sys.argv[1]),'platform',paired)
