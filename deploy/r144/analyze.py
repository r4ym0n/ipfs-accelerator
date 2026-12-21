"""R144. Estimate lead-time sensitivity from static R137 event logs, no HTTP replay."""
from pathlib import Path
import json
import sys
from statistics import median


def report(samples):
    ok = [x for x in samples if x.get("ok")]
    out = dict(events=len(samples), ok=len(ok), retry404=sum(bool(x.get("retry404")) for x in samples))
    if not ok:
        return out
    total = [x["logo_end"] for x in ok]
    meta = [x["metadata_end"] for x in ok]
    image = [x["logo_end"] - x["logo_start"] for x in ok]
    out.update(metadata_ms=round(median(meta), 2), image_ms=round(median(image), 2),
               full_ms=round(median(total), 2), metadata_under200=sum(m < 200 for m in meta),
               image_under200=sum(m < 200 for m in image),
               leads={ms: sum(t < ms + 200 for t in total) for ms in (0,100,300,500,1000)})
    return out


def summarize(dirs):
    rows = {}
    for d in sorted(dirs):
        if not (d/"result.json").is_file():
            continue
        with (d/"events.jsonl").open() as f:
            events = list(map(json.loads, f))
        users = {x["token"]: x for x in events if x.get("kind")=="user" and x["arm"]=="pool"}
        for x in events:
            if x["kind"]=="chain" and x["uri_kind"]=="http":
                rows.setdefault(x["token"], users.get(x["token"], {}))
    samples = list(rows.values())
    return {"all":report(samples), **{h:report([x for x in samples if x.get("host")==h])
            for h in ("j7m.io","meta.uxento.io","meta.thecompanysol.fun")}}


if __name__=="__main__":
    print(json.dumps(summarize(map(Path,sys.argv[1:]))))

