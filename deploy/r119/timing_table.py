from analyze import series,summarize
def build(paths,window,fmt):
    d=summarize([pair for p in paths for pair in series(p)])
    parts=['<h2>时间核对</h2><section><table><tr><th>指标</th><th>样本</th><th>最小</th><th>中位</th><th>P95</th><th>最大</th></tr>']
    for k,title in [('log_minus_slot_ms','事件减同 slot 通知 (ms)'),('slot_gap','最新已见 slot 减事件 slot'),('lead_ms','PumpDev 领先 (ms)'),('ready_ms','提示至服务完成 (ms)'),('margin_ms','服务完成领先 (ms)')]:
        if d[k]:parts.append('<tr><td>'+title+'</td>'+''.join('<td>'+str(i)+'</td>' for i in d[k])+'</tr>')
    parts.append('</table></section><small>独立 WebSocket 使用同一 RPC 提供商。slot 差异用于排查消息错位，不能单独测量绝对链上延迟。服务完成时间使用数据库记录，可能包括 pin 和重试。</small><h2>按事件到达时的状态拆分</h2><section><table><tr><th>范围</th><th>样本</th><th>对照低于 200 ms</th><th>加速低于 200 ms</th><th>对照 P50</th><th>加速 P50</th></tr>')
    for k,title in [('ready','服务已完成'),('pending','服务尚未完成'),('late','提示未领先'),('unknown','未记录完成时长'),('unmatched','未匹配 IPFS'),('other','其他来源'),('lead_le500','提示领先不超过 500 ms，含晚到'),('lead_gt500','提示领先超过 500 ms'),('near_slot','已见 slot 与事件相差不超过 1')]:
        if k not in d['groups']:continue
        s=d['groups'][k]
        parts.append(f"<tr><td>{title}</td><td>{s['race']['n']}</td><td>{s['base']['lt200']}</td><td>{s['race']['lt200']}</td><td>{fmt(s['base']['p50'])}</td><td>{fmt(s['race']['p50'])}</td></tr>")
    return ''.join(parts)+'</table></section><small>末尾按提前量和 slot 筛选的子集与前面的状态分组重叠。服务状态不代表每个块的可用时间。</small>'
