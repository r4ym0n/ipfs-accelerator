from pathlib import Path
d=Path('research/rounds/r96')
s=Path('research/rounds/r93/run3.py').read_text().replace('import service,chain,reader','import service,chain,reader\nfrom race import race')
s=s.replace("        arms.append('warm')","        io=stack.enter_context(cf.ThreadPoolExecutor(24))")
s=s[:s.index('            return [pool.submit')]+"""            calls=[(reader.user,'base',gw['base'],r,log,True),(race,io,gw,r,log)]
            return [pool.submit(*call) for call in (calls if len(seen)%2 else calls[::-1])]
"""+s[s.index('        time.sleep(5)'):]
(d/'run3.py').write_text(s)
s=Path('research/rounds/r93/summary.py').read_text().replace("['base','pool','warm']","['base','race']").replace("['pool','warm']","['race']").replace("warm=data['warm']","warm=data['race']").replace('warm_errors','race_errors')
s=s.replace("    return result","    result['routes']=dict(collections.Counter(x['metadata_winner']+'_'+x['logo_winner'] for x in warm.values() if x['ok']))\n    return result")
(d/'summary.py').write_text(s)
s=Path('research/rounds/r93/loop.py').read_text().replace("['base','pool','warm']","['base','race']").replace("['pool']","['race']").replace('按需、选路、常驻','按需与分阶段竞速').replace('选路达标','竞速达标')
(d/'loop.py').write_text(s)
