"""Observe the public page while new Solana launches are independently read via Kubo."""
import asyncio,subprocess,sys
from logo_sources import ROOT,main
import pump_chain,ws_user
async def paired(seconds,log,gw,pool):
    seen=set()
    def emit(**x):
        if 'token' not in x:
            log(kind='subscription',**x)
            return
        if x['token'] not in seen:
            seen.add(x['token'])
            log(kind='chain',**x)
            if x['meta']:pool.submit(ws_user.user,'independent',gw,x,log)
    pump_chain.emit=emit
    with subprocess.Popen([ROOT/'.browser-env/bin/python',ROOT/'research/experiments/nats_page.py','coin/HAcCiXUyRs4ygH6cEJSGbGkuh3pV1BEU6ud5wVVQKmXL',str(seconds-10)],stdout=subprocess.PIPE,cwd=ROOT) as b:
        log(kind='browser',folder=b.stdout.readline().decode().strip())
        await pump_chain.run(seconds,'api.mainnet.solana.com')
        log(kind='exit',code=await asyncio.to_thread(b.wait))
if __name__=='__main__':main(65,'stream-match',paired)
