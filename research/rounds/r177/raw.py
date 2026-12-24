import sys,time,json,concurrent.futures as cf
from roots import test

ids=open('runs/r177/ids').read().splitlines()
def check(h):
    for i in map(int,sys.argv[1:]):
        if test(i,ids[i-1],h) in (401,403,429):break
        time.sleep(.5)
with cf.ThreadPoolExecutor(2) as pool:
    list(pool.map(check,['gateway-v3.pinata.cloud','ipfs.filebase.io']))
