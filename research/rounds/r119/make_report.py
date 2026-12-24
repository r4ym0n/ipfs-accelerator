from pathlib import Path
s=Path('research/rounds/r118/report.py').read_text().replace('r118','r119').replace('R118','R119').replace('VM','香港')
s=s[:s.index('pairs=[]')]+s[s.index("parts.append('<p>从收到链上"):]
s=s.replace('两组从空仓启动，只有加速组通过 PumpDev 提前请求 IPFS 内容','两个按需节点均从空仓启动。加速组还可访问常驻预热网关，分别取最快返回的有效 metadata 和原图')
s=s.replace('from phase_table import build','from timing_table import build')
Path('research/rounds/r119/report.py').write_text(s)
s=Path('research/rounds/r118/test_report.py').read_text().replace('r118','r119').replace('VM','香港')
Path('research/rounds/r119/test_report.py').write_text(s)
