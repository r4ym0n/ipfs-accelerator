"""R133 full-page retrospective coverage vs resident PumpDev. Read-only, no request replay."""
from collections import Counter
from pathlib import Path
import sqlite3
import json
from trial import digest
from score import read


def analyze(root, db):
    summary = Counter()
    strata = {}
    groups = {k: Counter() for k in ('meta','logo')}
    for d in sorted(root.glob('w[0-9][0-9]')):
        ads = list(read(d/'ads.jsonl'))
        if not ads or ads[-1]['kind'] != 'end':
            continue
        start = ads[0]['t']
        end = ads[-1]['t']
        summary['windows'] += 1
        first = {}
        for row in ads:
            if row['kind'] == 'page':
                keys = row['mh']
                for i,h in enumerate(keys):
                    if h in first:
                        continue
                    size = 'small' if len(keys)<20 else 'large'
                    loc = 'first' if i==0 else 'last' if i==len(keys)-1 else 'middle'
                    band = 'train' if d.name <= 'w07' else 'test'
                    group = strata.setdefault('-'.join([band,size,loc]), Counter())
                    group['keys'] += 1
                    first[h] = row['t'], group
        probed = {x['mh']:x for x in read(d/'live.jsonl') if 'mh' in x}
        for meta, image, ms in db.execute("""SELECT t.meta_cid,t.cid,s.first_ms FROM tokens t
                        JOIN token_sources s USING(token_key)
                        WHERE s.first_source='pumpdev' AND s.first_ms >= ? AND s.first_ms < ?""",
                        ((start+30)*1000,(end-30)*1000)):
            summary['rows'] += 1
            t = ms/1000
            for k,cid in [('meta',meta),('logo',image)]:
                h = digest(cid)
                if not h:
                    continue
                g = groups[k]
                g['known'] += 1
                if h not in first:
                    continue
                lead = t-first[h][0]
                if k=='meta' and lead>0:
                    first[h][1]['early'] += 1
                g['observed'] += 1
                g['before' if lead > 0 else 'late'] += 1
                g['lead_over_1s'] += int(lead > 1)
                p = probed.get(h, {})
                if k == 'meta' and p.get('t', t) < t:
                    g['selected'] += 1
                    if p.get('done',t) < t and digest(p['image']) == digest(image):
                        g['ready'] += 1
    return dict(summary=summary, strata=strata, **groups)


if __name__ == '__main__':
    db = sqlite3.connect('file:/var/lib/ipfs-preheat70/state.sqlite?mode=ro', uri=True)
    try:
        print(json.dumps(analyze(Path('/opt/lab133'), db)))
    finally:
        db.close()

