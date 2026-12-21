"""Count all scheduled requests, including deadlines. Never impute missing times."""
import collections
import json
import sys
from stats import dist


def ok(r, arm):
    x = r.get(arm, {})
    return (x.get('status') == 200 and x.get('size',0)>0 and
            x.get('mime','').startswith('image/') and x.get('ms',10001)<=10000 and
            bool(x.get('sha')) and x['sha']==r.get('digest',x['sha']))


def imported(r):
    return 'imported' in r and 'error' not in r['imported']


def summary(rows):
    print('N',len(rows),'receiver',collections.Counter(r['receiver'] for r in rows))
    print('click skew',dist(abs(r['plain']['start']-r['side']['start']) for r in rows if r['status']=='pair'))
    print('mismatch',sum(len({r.get(k,{}).get('sha') for k in ('plain','side')}-
                              {None,r.get('digest')})>0 for r in rows if r.get('digest')))
    for arm in ('plain','side'):
        good = [r for r in rows if ok(r,arm)]
        print(arm,'root hot',sum(r.get(arm,{}).get('hot',False) for r in rows),
              'first',dist(r[arm]['first'] for r in good),
              'fail',collections.Counter(r.get(arm,{}).get('error',r.get(arm,{}).get('mime')) for r in rows if not ok(r,arm)))
        for clock, times in [('GET',[r[arm]['ms'] for r in good]),
                             ('event',[r[arm]['end']-1000*r['t0'] for r in good])]:
            print(clock,dist(times),[sum(t<=cut for t in times) for cut in (500,1000,3000,10000)])
    both = [r for r in rows if ok(r,'plain') and ok(r,'side')]
    delta = [r['plain']['ms']-r['side']['ms'] for r in both]
    print('both/saved',dist(delta),'wins',sum(x>0 for x in delta),
          'equal bytes',sum(r['plain']['sha']==r['side']['sha'] for r in both),
          'only side',sum(ok(r,'side') for r in rows)-len(both),
          'only plain',sum(ok(r,'plain') for r in rows)-len(both))
    if any('rpc_ms' in r.get('imported',{}) for r in rows):
        # The external writer cannot read the node's blockstore at write time.
        print('pre-write root presence unavailable')
        return
    inflight = [r for r in rows if imported(r) and ok(r,'side') and r['imported'].get('hot') is False
                and not r['side']['hot'] and r['side']['start']<r['imported']['start']<=r['side']['end']]
    print('inflight end-import ms',dist(r['side']['end']-r['imported']['end'] for r in inflight),
          'wins',sum(not ok(r,'plain') or r['plain']['ms']>r['side']['ms'] for r in inflight))


def analyze(file):
    with open(file) as stream:
        events = list(map(json.loads,stream))
    trials = [r for r in events if r['kind']=='trial']
    rows = [r for r in trials if 'delay' in r]
    print(file,events[-1]['kind'],collections.Counter(r['status'] for r in trials))
    print('platform',collections.Counter(r['launchpad'] for r in rows),
          'route',collections.Counter(r.get('route') for r in rows),
          'multi',sum(r.get('blocks',0)>1 for r in rows),
          'car',sum(r.get('car_bytes',0) for r in rows),
          'imported',sum(map(imported,rows)),
          'already present',sum(r['imported']['hot'] for r in rows if 'hot' in r.get('imported',{})) if any('hot' in r.get('imported',{}) for r in rows) else 'unknown')
    external = [r for r in rows if 'rpc_ms' in r.get('imported',{})]
    if external:
        print('RPC / handoff ms',dist(r['imported']['rpc_ms'] for r in external if imported(r)),
              dist(r['handoff_ms'] for r in external if imported(r)),
              'errors',collections.Counter(r['imported'].get('error') for r in external if not imported(r)))
        for multi in (False,True):
            subset = [r for r in external if imported(r) and (r['blocks']>1)==multi]
            print('multi' if multi else 'single','RPC / handoff',
                  dist(r['imported']['rpc_ms'] for r in subset),dist(r['handoff_ms'] for r in subset))
    audited = [r for r in rows if 'offline' in r]
    if audited:
        print('offline matches CAR',sum(bool(r.get('digest')) and
              r['offline'].get('sha')==r['digest'] for r in audited),'of',len(audited))
        for arm in ('warm_plain','warm_side'):
            print(arm,dist(r[arm]['ms'] for r in audited if ok(r,arm) and r[arm]['hot']))
    print('verified pairs',sum(bool(r.get('digest')) and ok(r,'plain') and ok(r,'side') for r in rows))
    print('per receiver (n, wins)',[(len(sub),sum(ok(r,'side') and
          (not ok(r,'plain') or r['side']['ms']<r['plain']['ms']) for r in sub))
          for sub in ([r for r in rows if r['receiver']==i] for i in (0,1))])
    for delay in (50,1000,None):
        print('delay',delay)
        summary([r for r in rows if delay is None or delay==r['delay']])


if __name__=='__main__':
    for file in sys.argv[1:]:
        analyze(file)
