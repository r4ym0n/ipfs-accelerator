from stats import load,compare
import sys
def run(paths):
    data=[load(path) for path in paths]
    names=['demand','light','assist']
    rows=[row for d,e,p,m,h,s in data for row in p.values()]
    compare('combined',rows,names)
    selected=[r for d,e,p,m,h,s in data for k,r in p.items() if s.get(k,{}).get('status')=='launch']
    compare('launch',selected,names)
    compare('others',[r for d,e,p,m,h,s in data for k,r in p.items() if s.get(k,{}).get('status')!='launch'],names)
    if selected:
        print('500ms launch hits',[sum(r[a]['ok'] and r[a]['logo_end']<=500 for r in selected) for a in names])
if __name__=='__main__':run(sys.argv[1:])
