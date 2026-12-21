"""Only compare completed paired trials, re-check against the frozen public manifest."""
from research_metrics import *
from region59 import report
import csv
def compare(vm,hk,output):
    dirs=[Path(vm),Path(hk)]
    results=[]
    schedules=[]
    for d in dirs:
        r=read(d)
        assert r[-1]['kind']=='end' and r[0]['kind']=='ready'
        schedules.append(r[0]['start'])
        print(d.name,'peers',r[0]['peers'])
        a,valid=report(d)
        assert all(x['logo_end']<=10000 for x in a if x['ok'])
        print('states',C((x.get('metadata_flight'),x.get('logo_flight')) for x in a))
        print('errors',C((x.get('step'),x.get('error')) for x in a if not x['ok']))
        print('dispatch offset',q(1000*(x['t0']-schedules[-1]-i*12) for i,x in enumerate(a)))
        for name,left,right in [('metadata','metadata_start','metadata_end'),('image','logo_start','logo_end'),('image first byte','logo_start','logo_first')]:
            print(name,q(a[i][right]-a[i][left] for i in valid))
        results.append((a,valid))
    assert schedules[0]==schedules[1]
    (a,u),(b,v)=results
    both=sorted(u.keys()&v.keys())
    skews=[abs(x['t0']-y['t0'])*1000 for x,y in zip(a,b)]
    print('schedule',schedules[0],'skew ms',q(skews),max(skews))
    print('verified both',len(both),'either only',len(u)-len(both),len(v)-len(both))
    for name,fn in [('end',lambda r:r['logo_end']),('meta',lambda r:r['metadata_end']),('image',lambda r:r['logo_end']-r['logo_start'])]:
        diff=[fn(b[i])-fn(a[i]) for i in both]
        print(name,'hk - vm',q(diff),'hk wins',sum(x<0 for x in diff))
    print('winners >100/250/500ms',[sum(u[i]-v[i]>t for i in both) for t in (100,250,500)])
    with Path(output).open('w',newline='') as out:
        f=csv.writer(out)
        f.writerow(['index','image','skew_ms','vm_ms','hk_ms','hk_minus_vm_ms','vm_error','hk_error'])
        for i in range(len(a)):
            f.writerow([i,a[i].get('image',''),round(skews[i],3),u.get(i,''),v.get(i,''),round(v[i]-u[i],3) if i in both else '',a[i].get('error',''),b[i].get('error','')])
if __name__=='__main__':compare(*sys.argv[1:])
