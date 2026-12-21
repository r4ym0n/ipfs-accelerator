from pathlib import Path
import csv,sys,collections,statistics
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'r125'))
from join import mh,json
def score(src,results):
    data=list(map(json.loads,src.read_text().splitlines()))
    with results.open() as f:labels=list(csv.DictReader(f))
    images={x['mint']:mh(x['cid']) for x in labels if x['role']=='image'}
    truth={mh(x['cid']):images.get(x['mint']) for x in labels if x['role']=='meta'}
    for group in sorted({x['group'] for x in data}):
        rows=[x for x in data if x['group']==group]
        print(group,len(rows),'matched meta/image',sum(x['mh'] in truth for x in rows),sum(x['mh'] in images.values() for x in rows),'status',collections.Counter(x.get('status') for x in rows),'kind',collections.Counter(x.get('kind',x.get('error')) for x in rows),'median ms',round(statistics.median(x['ms'] for x in rows),1),'bytes',sum(x.get('read',0) for x in rows))
        print('image links',sum(bool(x.get('image')) for x in rows),'matching original',sum(bool(x.get('image')) and mh(x['image'])==truth.get(x['mh']) for x in rows))
if __name__=='__main__':
    for p in sys.argv[2:]:score(Path(p),Path(sys.argv[1]))
