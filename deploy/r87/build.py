from pathlib import Path
import json
out=Path('runs/r87').resolve()
src=Path('internal/engine/bitswap.go').resolve()
s=Path('runs/r85/probe.go').read_text()
def replace(a,b):
    global s
    assert s.count(a)==1,a
    s=s.replace(a,b)
replace('started := time.Now()', 'started := time.Now();var connected,sent int64')
replace('"us": time.Since(started).Microseconds()', '"connect":connected,"sent":sent,"us":time.Since(started).Microseconds()')
replace('status = "stream"','connected=time.Since(started).Microseconds();status="stream"')
replace('status = "waiting"','sent=time.Since(started).Microseconds();status="waiting"')
replace('for start := 0; start < len(todo); start += 4 {','''_,errWindow:=os.Stat("rolling")
        width:=4
        if errWindow==nil {width=len(todo)}
        for start := 0; start < len(todo); start += width {''')
replace('min(start+4, len(todo))','min(start+width, len(todo))')
replace('for _, c := range part {','''launch:=func(c cid.Cid) {''')
replace('for range part {','''for _,c:=range part[:min(4,len(part))]{launch(c)}
            for idx:=range part {''')
replace('if e := publish(b); e != nil {','''if idx+4<len(part){launch(part[idx+4])}
                before:=time.Now()
                if e := publish(b); e != nil {''')
replace('f, e := os.OpenFile("peer.jsonl"','if len(os.Args[0])>=5 && os.Args[0][len(os.Args[0])-5:]==".test" {return os.Stderr};f,e:=os.OpenFile("peer.jsonl"')
i=s.index('\n',s.index('}',s.index('if e := publish(b)')))
s=s[:i]+'''
                json.NewEncoder(trace85).Encode(map[string]any{"root":root.String(),"put":c.String(),"size":len(b.RawData()),"at":time.Now().UnixMicro(),"us":time.Since(before).Microseconds()})'''+s[i:]
(out/'probe.go').write_text(s)
(out/'overlay.json').write_text(json.dumps({'Replace':{str(src):str(out/'probe.go')}}))
jobs=[{k:x[k] for k in ('token','meta','expected','sha','size')} for x in map(json.loads,Path('runs/window65-701e8ass/events.jsonl').read_text().splitlines()) if x['kind']=='pair']
assert len(jobs)==len(set(x['expected'] for x in jobs))==19
(out/'jobs.json').write_text(json.dumps(jobs))
