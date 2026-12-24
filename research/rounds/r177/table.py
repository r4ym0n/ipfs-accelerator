"""Join the VM and HK lab outputs by row number in the supplied fixture."""
import csv,json,collections,sys
from pathlib import Path
def load(path):
    return list(map(json.loads,open('runs/'+path+'.jsonl')))
def indexed(rows):return {x[0]:x for x in rows}
hk=indexed(load('r177/hk'))
vm=indexed(load('r177/compare'))
idx={x['i']:x for x in load('r177/ipni')}
pin={x['i']:x for x in load('r177/single') if 'bitswap-v3.pinata.cloud' in x.get('target','')}
race=indexed([[b['i'],b,f] for b,f in load('r179/race')])
assert all(len(x)==50 for x in [hk,vm,idx,pin,race])
fallback={x['i']:x['fmt'] for x in load('r178/fallback') if 'fmt' in x}
out=csv.writer(sys.stdout)
out.writerow('序号 CID 大小KB 首次北京时间 节点变化 后续成功耗时秒 首次至成功间隔秒 IPNI 当前内容 VM单独PinataV3根块ms VM单独PinataV3完整ms HK原生ms HK加速ms HK赢家 VM原生ms VM加速ms R179_HK基线ms R179_Filebase完成ms含等待 R179_HK择优ms'.split())
for i,line in enumerate(open('runs/r177/sample'),1):
    c,k,t,ab,s,d=line.split()
    ip=' '.join(str(v) for v in idx[i]['peers'].values())
    p=pin[i]
    _,b,f=race[i]
    if hk[i][5] and vm[i][5]:assert hk[i][5]==vm[i][5]
    best=min([x['ms'] for x in (b,f) if x and x.get('ok')],default=None)
    out.writerow([i,c,k,t[:2]+':'+t[2:4]+':'+t[4:],ab,s,d,'Pinata v3' if 'v3' in ip else 'Pinata v1' if ip else '404',hk[i][4] or vm[i][4] or fallback.get(i),
        p['root'] if p['root']>=0 else None,p['ms'] if p['ok'] else None,*hk[i][1:4],*vm[i][1:3],
        b['ms'] if b.get('ok') else None, f['ms'] if f and f.get('ok') else (str(f.get('status') or f.get('skip') or 'failed')+'未完成' if f else None),best])
