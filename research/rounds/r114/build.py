from pathlib import Path
s=Path('runs/r112/run.py').read_text()
s=s.replace('from race import race','from race import race\nimport httpsleg')
s=s.replace("if not r['meta']:return []","""if not r['meta']:
                if r.get('ref'):
                    return [pool.submit(httpsleg.read,a,gw,r,log) for a in (['base','race'] if len(seen)%2 else ['race','base'])]
                return []""")
s=s.replace("chain.run(sec,'api.mainnet.solana.com')","chain.run(sec,'api.mainnet.solana.com',include_http=True)")
s=s.replace('        time.sleep(5)','        httpsleg.reset()\n        time.sleep(5)')
Path('research/rounds/r114/run.py').write_text(s)
