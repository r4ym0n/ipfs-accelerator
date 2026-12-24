from pathlib import Path
s=Path('research/rounds/r115/run.py').read_text()
s=s.replace('import httpsleg','import httpsleg,slotwatch').replace("uri_kind=r['uri_kind']","uri_kind=r['uri_kind'],slot=r['slot']")
s=s.replace('        seen=set()',"""        http={a:stack.enter_context(cf.ThreadPoolExecutor(4,thread_name_prefix=a)) for a in ('base','race')}
        seen=set()""").replace('pool.submit(httpsleg.read','http[a].submit(httpsleg.read')
s=s.replace("asyncio.run(chain.run(sec,'api.mainnet.solana.com',include_http=True))","asyncio.run(slotwatch.run(chain,log,sec))\n        slotwatch.match(d,log)")
Path('research/rounds/r119/run.py').write_text(s)
