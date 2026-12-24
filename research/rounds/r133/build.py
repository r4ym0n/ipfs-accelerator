from pathlib import Path
src=Path('research/rounds/r131/live.py').read_text()
src=src.replace('candidate(key,t,gw)','candidate(key,t,gw,group)').replace("local.h,key,'live',t","local.h,key,group,t")
src=src.replace('time.monotonic()+161','time.monotonic()+235').replace('random.Random(131)',"random.Random(13300+int(sys.argv[1]))").replace('len(seen)<180','len(seen)<300').replace('len(seen)>=180','len(seen)>=300')
src=src.replace("""            keys=r['mh'][:10]
            for k in rng.sample(keys,min(2,len(keys))):""","""            keys=r['mh']
            if not keys:continue
            if len(keys)>=20:
                pairs=[(rng.choice(keys[:10]),'front'),(rng.choice(keys[10:]),'rest')]
                rng.shuffle(pairs)
            else:pairs=[(rng.choice(keys),'small')]
            for k,group in pairs:""")
src=src.replace("pool.submit(candidate,k,r['t'],gw)","pool.submit(candidate,k,r['t'],gw,group)")
src=src.replace('while not halt.is_set() and time.monotonic()<end', "while not halt.is_set() and not Path('../STOP').exists() and time.monotonic()<end")
assert 'group)]' not in src and 'pool.submit(candidate' in src and "k,r['t'],gw,group" in src
Path('research/rounds/r133/live.py').write_text(src)
