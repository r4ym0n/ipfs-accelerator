"""Render both research indexes from one reviewed outline. Fail on missing or duplicate rounds."""
import html,re
from pathlib import Path
from collections import Counter
DOC=Path(__file__).resolve().parents[1]/'docs'
base=[
('能否把原 CID 主动送入节点？','lab/REPORT.md','隔离容器导入 CAR 后，按原 CID 离线读回并比较字节。Boxo 无请求收块 6/6 到达、0/6 保存，主动请求后 6/6 可复读。受控推送采用校验后导入。'),
('能否从 P2P 获知未知新币？','lab/REPORT.md','IPNI 广告中 93 个事后关联图片根有 20 个匹配，4 个早于事件。缺少 mint 绑定。DHT 和广告保留作路由研究。'),
('已知 CID 应向谁请求？','lab/REPORT.md','早期索引选点后的 55/55 根均指向同一 Pinata Bitswap 对端。保留定向连接，跨窗口验证见 R54。'),
('如何区分写入、就绪与用户首访？','WS_BENCHMARK.md','合并前的双文件离线确认、合并后的 Processor 就绪以及用户真实 GET 终点不同。后续以独立通知为 T0，计入解析、排队和超时。')]
tree=[
('发现新币','什么时候能知道该取哪张图？',[
('链上与平台事件',[1,29,31,56],'保留','R56 中 PumpDev 匹配 63 个，58 个比 processed 先到。要分开测通知提前量与图片可用时间。'),
('HTTP 与图片代理',[2,3,4,5,17],'低优先','R05 中匹配的 17 个页面根仅 1 个早于用户发起取图。页面能给根，但常常来不及。'),
('NATS 与 Advanced',[6,7,8,30,33,34,35,57,73,74,75,80,81],'待验证','R57 详情页 homeFeedNew 仅匹配 2/55，均晚到。香港详情页收到 24 条 homeFeedNew，同期新币匹配 0/44。R81 新 HAR 15 个 IPFS 样本均先有图片再订阅交易。'),
('Pump.fun 新币流',[9,36,37,43,61,77,78,83],'已实测','香港纯脚本 62 个提示匹配，但仅 3 个赶在 metadata 前，500 ms 两组均完成 54 个。')]),
('筛选平台','哪些网站真的给出了可验证的原图？',[
('GMGN 新币列和热搜',[10,20,21,22,23,24,25,26,27,28,32,41],'预览可用','R28 的 22 对 WebP 与原图摘要均不同。可独立评估预览，不能当作原 CID 的字节。'),
('Axiom、Padre 和 DEX Screener',[11,12,13,42],'待验证','Axiom 访问受限，Padre 未验证新币列更新。缺失观测不能按零命中处理。'),
('BSC 现场版',[155],'v0.1.7','Flap WS 10/10、RPC 11/12，成功的 21 条均已复读。'),
('Four.meme 与 Flap',[14,15,38,40],'待验证','Four.meme 列表含图片路径，Flap 榜单有图片根。历史榜单不足以证明领先创建通知。'),
('Raydium 双根来源',[16,18,19,39],'限制预热','LaunchLab 历史 265 个 mint 中 102 个有双根。R18–19 全量预热未改善 10 秒完成率。')]),
('验证直接取图','哪一步可以安全地省掉？',[
('已知图片根的历史对照',[44,45],'保留','同一批根交换角色，检验跳过串行等待的机会。历史已知答案不代表真实来源命中率。'),
('页面触发的并行下载',[46,47,48,49,50],'限制预热','低并发首秒出现收益，排队与并发会影响结果。R48 记录读取失败，T0 为页面请求。'),
('重复图片与可信映射',[52,53,62],'保留','累计 1069 个 mint。R62 事先固定 192 个映射，实时命中 7/56，配对中位节省 261 ms。'),
('独立生成图片提示',[64,66],'保留','R64 观察到提示中位提前 247 ms。R66 同机实时投递，65 对中 47 对更快，配对中位节省 105 ms，10 秒内完成数持平。')]),
('缩短网络等待','怎样更快拿齐可验证的块？',[
('筛选机会与发布时序',[141,142,143],'已复算','90 次漏选中 75 次在同页选错。理想 head 时间仅再增加 3 个机会。'),
('HTTPS 与尾延迟',[144,145],'原型','提前获取依赖可信信号。按真实请求跟踪常驻就绪率。'),
('长尾无图与同机兜底',[175,176],'双出口','香港历史慢图 3 秒内完成从 5/8 到 8/8，实时收益待测。'),
('双平台长窗',[173,174],'双出口','香港 Four 386 个合约确认，Flap 双源停用后 0/245。'),
('创建事件与页面',[171,172],'香港','Four.meme 10/10 提前取得路径，4/10 候选结果低于 200 ms。'),
('实时首图',[168,169,170],'双出口','香港 28 个 Flap 合约完整读图 P50 333 ms，首次 CID 568 ms。Four.meme 静态图单独 22 ms。'),
('Logo 预览',[165,166,167],'双出口','完整路径两地各 5/5，渐进 JPEG 64 KiB 可预览，非交错 PNG 不能照搬。'),
('Logo 长尾',[160,161,162,163,164],'双出口','5 个目录关联全部 237 个 504，4 个裸根复现约 30 秒首包超时。8 MiB 实验入口恢复金羊，冷读 12 对更快。Flap 64 宽图中位 1364 B。'),
('香港入口复核',[158,159],'短窗','双侧连接双源后，Solana 26/33 对更快，BSC 11/24 对更快，BSC 全量 P95 上升。'),
('Go 请求入口',[156,157],'VM 试点','关闭预热 P50 856 → 413 ms，入口加预热 614 → 336 ms，离线回放 12/12。'),
('外接 Kubo 在途复用',[154],'回放','在线直读 24/24，串行等预热无增益。断网时等预热读回 12/12。'),
('候选源增量',[153],'历史复算','香港第三路仅供 1 个块，双源已完成 139/139 个支持请求。'),
('外接版现场配对',[152],'VM 实测','同一 processed 事件分别请求两个独立 Kubo，失败与未覆盖事件保留。'),
('加速器自主连接',[151],'v0.1.4','77 个获胜块中 WN6 62、Pinata 15、Filebase 0。'),
('外接节点引导配置',[150],'v0.1.3','启动可选连接，显式持久化新增两条，重复启动新增零条。'),
('一键启动与配置一致性',[149],'v0.1.2','默认配置自动构建并连接外部测试节点。验证 .env.example 与 Compose 渲染结果一致。'),
('外接 Kubo 与 Python 调度',[148],'v0.1.1','78 条回放的 SQLite 入队完整调用中位 29.511 → 5.183 ms。外接 VM 全量 P50 445.82 ms。'),
('现场试点与独立节点',[146,147],'v0.1.0','离线启动与重启通过。VM 63/74 完成，全量 P50 420.76 ms。'),
('广告预热与全量验收',[137,138,139,140],'循环已启动','纯广告 97 个事件无提前复用。混合链路 40 个事件复用 2 个，19 个低于 200 ms，无新增跨线命中。'),
('广告预过滤与时间关联',[134,135,136],'前六窗回放','小页保留 6/8 提前样本。56 份中有 18 份原图哈希在此前 5 秒出现，尚需验证预测成本。'),
('分时盲抽与延迟关联',[133],'采样完成','香港已采 8 个窗口，分组统计页前段、后段与小页候选。未计入用户延迟。'),
('未知 mint 时能否先读完原图？',[127,128,129,130,131,132],'已实测','180 个盲选哈希读完 4 张原图，1 张在用户窗口结束后获创建交易验证。早于 PumpDev 117.35 秒，尚无用户加速对照。'),
('Pinata 广告能否提前发现原图？',[124,125,126],'已实测','56 个不同原图根匹配 14 个，只有 2 个早于 PumpDev。广告对象时间中位晚 6.85 秒。'),
('Pinata 连接与新上传提示',[122,123],'已实测','复用连接中位节省 11.36 ms，两组各 15/32 根在 200 ms 内完成。Pump 查询样本 4 个均 404。'),
('香港 slot 校准和图片路径',[119,120,121],'已实测','110 个事件全量 P50 175.55 ms，PumpDev 领先中位数 156.21 ms。WN6 双阶段 4/17 达标。TLS 预连接仅 1/3 匹配，暂不推广。'),
('VM 冷请求与主动预取',[116,117,118],'已实测','空仓 48 个首次根中 40 个及时取得 metadata，仅 1 个及时读完原图。R118 提示提前 11.36 秒，链上消息后等 11.39 ms，提示至就绪仍需 392.88 ms。'),
('全量验收与 HTTPS 覆盖',[113,114,115],'已实测','R115 全量 P50 175.99 ms，完成 69/78，成功 P95 773.12 ms。HTTPS 仅完成 8/17。'),
('IPFS Check 与完整原图验收',[110,111,112],'已实测','香港三窗 95 对全部完成，P50 342.2 → 52.1 ms，首次图片根 169 ms。全量 139 个含未支持事件 P50 339.1 ms。'),
('首字节与本地写入',[51],'已定位','历史图片首字节中位 823 ms，首块写入约 8.5 ms。优先看网络和剩余块。'),
('HTTP 原始块与传输选择',[106,107,108,109],'复测中','QUIC 未增加 200 ms 完成数。HTTP 原始块赢 93 次，叠加常驻后两窗 56 次中的 37 次在 200 ms 内读完。首次图片根成功样本 P50 36.9 ms。'),
('DHT 候选与前瞻供块',[100,101,102,103,104,105],'维持双路','两批 70 个 Peer，4 个新增候选在 12 个留出根上均未快过原双路。香港实时第三路 160 次块竞争只赢 1 次。'),
('直连对端与连接复用',[54,55,85,89,90,92,93,94,97,98,99],'保留','短期赢家跨窗口失效。Filebase 长连接在 16 对历史 metadata 上全胜，不能外推新图可用率。R85 香港 66 对仅两根重试，未见整条链路收益。R90 后续开流发送中位 0.056 ms，等块 163 ms。R94 实时 80 个事件，连接池与按需均只有 23 个在 200 ms 内完成。R97 增加 Filebase，168 次块请求未抢先。'),
('多块图片批次',[65,67,68,88,91],'待验证','R65 单张大图 8 块胜 37/38。R67–68 混合负载 10 秒完成为 4 块 75、8 块 79、自适应 85，分母均为 108。85 次超时中 77 次伴随根任务满载且缺少直连完成记录。R88 滚动快 19 轮共 38 轮，R91 实时未触发。')]),
('交付与部署','用户是否真正受益？',[
('前台容量',[58,69],'限制预热','后台并发 4 降为 2，前台 busy 从 16 降至 0，代价是少试一半候选。R69 排队使 10 秒完成 95 → 102，首秒 39 → 33。'),
('独立节点实时对照',[60,63,86,87],'保留','R60 有 41 次接入在途 metadata。R63 实时双方均完成 43/44，回放正确提示省 361 ms，错误提示多花 258 ms。R86 后发用户 14 次加入图片任务，其中 1 次已有约 1 MiB 写入。R87 历史大图 17 次按进度触发均接入。'),
('香港按需与预热拆分',[72,76,79,82,84,95,96],'已实测','有邻居的 112 个事件中，500 ms 原生 18、按需 75、预连接 80。R82 香港按需、轻量、叠加图片 500 ms 完成 29、27、27。共同超时根稍后可读。R95 常驻预热 P50 243 ms。R96 有邻居 40 对竞速 P50 154 ms，零邻居窗 338 ms。'),
('完整预热服务',[70],'已实测','香港常驻预热运行中。109 对中首半秒完成 63 → 49，10 秒完成 101 → 104。优先排查 metadata 阶段退化。'),
('香港第二出口',[59],'保留','同步读取 20 个历史样本，两端均正确。香港 20 次用时更短，配对中位节省 375 ms。实时新币见 R70。')])]

def render():
    files={int(p.stem[1:]):p for p in (DOC/'rounds').glob('R[0-9][0-9]*.md')}
    ids=[n for _,_,branches in tree for _,ns,_,_ in branches for n in ns]
    assert Counter(ids)==Counter(files.keys()) and set(ids)==(set(range(1,max(ids)+1))-{71}), 'round coverage'
    assert all((DOC/link).exists() for _,link,_ in base)
    titles={n:re.sub(r'^# R\d+ · ','',p.read_text().splitlines()[0]) for n,p in files.items()}
    goal='从新币通知到完整、可核验的原图'
    desc='以本机收到独立用户通知为起点。优先看 0.5、1、3、10 秒完成数，再看共同成功的配对差与摘要冲突。'
    md=['# IPFS Accelerator 研究树','[可搜索的交互版](research-tree.html) · [按时间读报告](REPORT.md) · [实验入口](../experiments/README.md)','## '+goal,desc,'## 协议基础与早期验证']
    cards=[]
    for label,link,note in base:
        md.append(f'- [{label}]({link})　{note}')
        cards.append(f'<article><a href="{link}">{label}</a><p>{note}</p></article>')
    md.append('## 路线图')
    flow=['```mermaid','flowchart TD','G["完整原图更早到达"]']
    nav=[]; sections=[]
    for i,(theme,question,branches) in enumerate(tree,1):
        flow.append(f'G --> B{i}["{theme}"]')
        nav.append(f'<a href="#b{i}">0{i}　{theme}</a>')
        for j,(title,ns,state,note) in enumerate(branches):
            flow.append(f'B{i} --> N{i}_{j}["{title} · {state}"]')
    md.append('\n'.join(flow+['```']))
    for i,(theme,question,branches) in enumerate(tree,1):
        md.extend([f'## 0{i}　{theme}',question])
        section=[f'<section id="b{i}"><h2><small>0{i}</small>{theme}</h2><p>{question}</p>']
        for title,ns,state,note in branches:
            md.extend([f'### {title} · {state}',note,' · '.join(f'[R{n:02d}](rounds/R{n:02d}.md)' for n in ns)])
            links=''.join(f'<a href="rounds/R{n:02d}.md"><b>R{n:02d}</b>{html.escape(titles[n])}</a>' for n in ns)
            tone='pending' if state.startswith('待') else 'good' if state=='保留' else ''
            section.append(f'<details><summary><span class="{tone}">{state}</span>{title}<em>{len(ns)} 轮</em><p>{note}</p></summary><div>{links}</div></details>')
        sections.append(''.join(section)+'</section>')
    md.extend(['## 跨分支依赖','R36 → R37 → R43 → R61 → R63 从历史绑定走到错误提示对照。R52 → R53 → R62 → R63 → R64 → R66 检验从已验证映射生成提示的覆盖。R51 → R60 → R65 → R67 / R68 → R69 追查根已到但原图仍慢的原因。R59 香港本地读取已配对，R70 同机预热与首次读取效果已分开验证。','新增轮次后更新 experiments/research_tree.py 的分组与证据，重新运行 python3 experiments/research_tree.py。编号缺失或重复会停止生成。'])
    routes = [
        ('图片提示从哪来', [36,37,43,61,63], '区分历史同帧、唯一绑定、已验证交付。'),
        ('自己生成提示', [52,53,62,63,64,66], '已验证同机提示收益，香港完整预热的收益不同，见 R70。'),
        ('多块取图', [51,60,65,67,68,69], '检查图片发起时仍占用的根任务名额。'),
        ('香港单机部署', [55,59,70,72], '香港按需本身较快，实时预热的首半秒完成数下降。')]
    paths=[]
    for label,nums,note in routes:
        chain=' → '.join(f'<a href="rounds/R{n:02d}.md">R{n:02d}</a>' for n in nums)
        paths.append(f'<article><b>{label}</b><div>{chain}</div><p>{note}</p></article>')
    tmpl=Path(__file__).with_name('tree_template.html').read_text()
    for k,v in dict(goal=goal,desc=desc,paths=''.join(paths),nav=''.join(nav),base=''.join(cards),sections=''.join(sections),count=str(len(ids))).items():
        tmpl=tmpl.replace('@@'+k+'@@',v)
    assert '@@' not in tmpl and '_RESULT' not in tmpl
    (DOC/'RESEARCH_TREE.md').write_text('\n\n'.join(md)+'\n')
    (DOC/'research-tree.html').write_text(tmpl)
    print(len(ids),'rounds',len(sections),'themes')
if __name__=='__main__':render()
