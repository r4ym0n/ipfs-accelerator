import probe,json,random,time
from pathlib import Path
def small():
    rand=random.Random(130)
    seen=set()
    start=time.time()
    with open('ads.jsonl') as src:
        src.seek(0,2)
        while len(seen)<48 and time.time()-start<86:
            pos=src.tell();line=src.readline()
            if not line.endswith('\n'):src.seek(pos);time.sleep(.15);continue
            r=json.loads(line)
            if r['kind']=='end':return
            if r['kind']!='page' or not 1<=len(r['mh'])<80 or time.time()-r['t']>4:continue
            if any('"status": '+str(v) in Path('blind.jsonl').read_text() for v in [401,403,429]):return
            k=rand.choice(r['mh'])
            if k not in seen:
                seen.add(k)
                yield k,'small_page',r['t']
if __name__=='__main__':probe.run(small())
