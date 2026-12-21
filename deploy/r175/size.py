import sys,json,collections,statistics
rows=[x for x in map(json.loads,open(sys.argv[1])) if x['kind']=='result' and x['site']=='flap' and 'available' in x]
for slow in (True,False):
    images=[x['image'] for x in rows if (x['available']>3000)==slow]
    print(slow,len(images),statistics.median(i['n'] for i in images),max(i['n'] for i in images),sum(i['n']>=1048576 for i in images),collections.Counter(i['state'] for i in images),collections.Counter(i.get('host') for i in images))
    print(collections.Counter(i.get('fmt') for i in images))
