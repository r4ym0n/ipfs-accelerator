import datetime
import json
import os
import sys

LEVELS = {'DEBUG':10,'INFO':20,'WARNING':30,'ERROR':40}


def emit(event, level='INFO', **fields):
    if LEVELS[level] < LEVELS.get(os.environ.get('LOG_LEVEL','INFO').upper(),20):
        return
    data = dict(at=datetime.datetime.now(datetime.timezone.utc).isoformat(timespec='milliseconds'),
                level=level,event=event,**fields)
    print(json.dumps(data,separators=(',',':')),file=sys.stdout,flush=True)
