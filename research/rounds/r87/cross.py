"""Generate crossover trial from the measured runner, preserving the original."""
from pathlib import Path
s=Path('research/rounds/r87/run.py').read_text()
s=s.replace("mode=='reverse'","mode=='crossrev'").replace("if a=='rolling':(work/'rolling').touch()","if a=='rolling':pass")
s=s.replace("t=time.time()", """swap=(i%2==1)
                for name in arms:
                    marker=d/name/'demand/rolling'
                    if (name=='rolling')!=swap:marker.touch()
                    elif marker.exists():marker.unlink()
                if swap:gw['base'],gw['rolling']=gw['rolling'],gw['base']
                log(kind='swap',token=j['token'],swap=swap)
                t=time.time()""")
s=s.replace('for task in tasks:task.result()',"""for task in tasks:task.result()
                if swap:gw['base'],gw['rolling']=gw['rolling'],gw['base']""")
s=s.replace("('join','forward','reverse','live')","('cross','crossrev')")
Path('runs/r87/cross.py').write_text(s)
