from pathlib import Path
s=Path('research/rounds/r96/run3.py').read_text()
s=s.replace("if a=='pool':(work/'pool').touch()", "service.BIN=Path.cwd()/a")
Path('runs/r109/run.py').write_text(s)
