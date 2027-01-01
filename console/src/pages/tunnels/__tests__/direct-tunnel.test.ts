import { describe, expect, it } from 'vitest';

import {
  MAX_MIDDLE_HOPS,
  deriveHopDirectionPreview,
  formatBindEndpoint,
  formatNodeEndpointLabel,
  intersectEntryPortRanges,
  isPublicUnicastIp,
  joinConnectEndpoint,
  normalizeChain,
  parsePortRangeSet,
  parseRemoteAddrs,
  relayStatusLabel,
  splitConnectEndpoint,
  summarizeDiagnoseByEntry,
  tunnelStatusSignal,
} from '@/features/direct-tunnel/helpers';
import type { TunnelFormNode } from '@/features/direct-tunnel/helpers';
import { NAV_GROUPS, ROUTES, TUNNEL_HUB_PATHS } from '@/router/paths';

function mkNode(
  role: 'entry' | 'middle' | 'exit',
  clientId: string,
  extra: Partial<TunnelFormNode> = {},
): TunnelFormNode {
  return {
    _key: `${role}-${clientId}`,
    hopGroup: role === 'middle' ? 1 : 0,
    accessMode: 'direct',
    extHost: '',
    extPort: '',
    client_id: clientId,
    role,
    hop_index: 0,
    listen_port: 0,
    connect_ip: '',
    protocol: '',
    strategy: 'fifo',
    priority: 100,
    ...extra,
  };
}

describe('Direct Tunnel 路由与辅助函数', () => {
  it('直连隧道与兼容转发路径已纳入隧道中枢高亮与命令面板索引', () => {
    expect(TUNNEL_HUB_PATHS).toContain(ROUTES.tunnels);
    expect(TUNNEL_HUB_PATHS).toContain(ROUTES.forwards);
    const allTargets = NAV_GROUPS.flatMap((g) => g.items.map((i) => i.to));
    expect(allTargets).toContain(ROUTES.tunnels);
    expect(allTargets).toContain(ROUTES.forwards);
  });

  it('parseRemoteAddrs 正确拆分换行与逗号并剔除空项', () => {
    expect(parseRemoteAddrs('1.1.1.1:443, 8.8.8.8:443\n\n [2001:db8::1]:80 ')).toEqual([
      '1.1.1.1:443',
      '8.8.8.8:443',
      '[2001:db8::1]:80',
    ]);
  });

  it('tunnelStatusSignal 正确映射五种运行状态', () => {
    expect(tunnelStatusSignal('running')).toBe('ok');
    expect(tunnelStatusSignal('pending')).toBe('warn');
    expect(tunnelStatusSignal('bind_error')).toBe('error');
    expect(tunnelStatusSignal('error')).toBe('error');
    expect(tunnelStatusSignal('stopped')).toBe('off');
  });

  it('splitConnectEndpoint 正确区分裸 IPv6 与各类 host:port 端点', () => {
    expect(splitConnectEndpoint('')).toEqual({ host: '', port: '' });
    expect(splitConnectEndpoint('203.0.113.10')).toEqual({ host: '203.0.113.10', port: '' });
    expect(splitConnectEndpoint('203.0.113.10:28888')).toEqual({
      host: '203.0.113.10',
      port: '28888',
    });
    expect(splitConnectEndpoint('2001:db8::8080')).toEqual({ host: '2001:db8::8080', port: '' });
    expect(splitConnectEndpoint('[2001:db8::1]')).toEqual({ host: '2001:db8::1', port: '' });
    expect(splitConnectEndpoint('[2001:db8::1]:28888')).toEqual({
      host: '2001:db8::1',
      port: '28888',
    });
    expect(splitConnectEndpoint('relay.example.com:28888')).toEqual({
      host: 'relay.example.com',
      port: '28888',
    });
  });

  it('joinConnectEndpoint 自动去括号防双括号并拒绝仅有端口无主机', () => {
    expect(joinConnectEndpoint('', '')).toEqual({ value: '' });
    expect(joinConnectEndpoint('203.0.113.10', '28888')).toEqual({
      value: '203.0.113.10:28888',
    });
    expect(joinConnectEndpoint('[2001:db8::1]', '28888')).toEqual({
      value: '[2001:db8::1]:28888',
    });
    expect(joinConnectEndpoint('2001:db8::1', '28888')).toEqual({
      value: '[2001:db8::1]:28888',
    });
    expect(joinConnectEndpoint('[2001:db8::1]', '')).toEqual({
      value: '2001:db8::1',
    });
    expect(joinConnectEndpoint('', '28888').error).toBeTruthy();
    expect(joinConnectEndpoint('203.0.113.10', '0').error).toBeTruthy();
    expect(joinConnectEndpoint('203.0.113.10', '70000').error).toBeTruthy();
  });

  it('normalizeChain 保留同层多中继分组、切回直连清空 connect_ip 并限制 7 层上限', () => {
    const res = normalizeChain([
      mkNode('entry', 'c-en', { connect_ip: 'stale' }),
      mkNode('middle', 'c-m1a', {
        hopGroup: 10,
        listen_port: 30001,
        accessMode: 'mapped',
        extHost: '203.0.113.10',
        extPort: '28881',
      }),
      mkNode('middle', 'c-m1b', {
        hopGroup: 10,
        listen_port: 30002,
        accessMode: 'direct',
        extHost: 'ignored',
        extPort: '9999',
      }),
      mkNode('middle', 'c-m2', {
        hopGroup: 30,
        listen_port: 30003,
      }),
      mkNode('exit', 'c-ex1', {
        listen_port: 31000,
        accessMode: 'mapped',
        extHost: '[2001:db8::1]',
        extPort: '28888',
      }),
      mkNode('exit', 'c-ex2', { listen_port: 31001 }),
    ]);

    expect(res.error).toBeUndefined();
    expect(res.nodes.map((n) => [n.client_id, n.role, n.hop_index, n.connect_ip])).toEqual([
      ['c-en', 'entry', 0, ''],
      ['c-m1a', 'middle', 1, '203.0.113.10:28881'],
      ['c-m1b', 'middle', 1, ''],
      ['c-m2', 'middle', 2, ''],
      ['c-ex1', 'exit', 3, '[2001:db8::1]:28888'],
      ['c-ex2', 'exit', 3, ''],
    ]);

    // 超过 7 层串行中转必须报错拒绝
    const tooMany: TunnelFormNode[] = [
      mkNode('entry', 'e'),
      ...Array.from({ length: MAX_MIDDLE_HOPS + 1 }, (_, i) =>
        mkNode('middle', `m-${i}`, { hopGroup: i + 1 }),
      ),
      mkNode('exit', 'x'),
    ];
    expect(normalizeChain(tooMany).error).toBeTruthy();
  });

  it('formatNodeEndpointLabel 对 listen_port=0 显示 :自动分配', () => {
    expect(formatNodeEndpointLabel({ connect_ip: '', listen_port: 0 })).toEqual({
      mapped: false,
      dialText: ':自动分配',
      localPortText: ':自动分配',
    });
    expect(
      formatNodeEndpointLabel({ connect_ip: '203.0.113.10:28888', listen_port: 31000 }),
    ).toEqual({
      mapped: true,
      dialText: '203.0.113.10:28888',
      localPortText: ':31000',
    });
  });

  it('normalizeChain 完整保留多入口节点顺序、独立 strategy 且统一 hop_index=0', () => {
    const res = normalizeChain([
      mkNode('entry', 'c-en1', { strategy: 'fifo', connect_ip: 'ignored' }),
      mkNode('entry', 'c-en2', { strategy: 'best_rtt', listen_port: 9999 }),
      mkNode('exit', 'c-ex1', { listen_port: 31000 }),
    ]);
    expect(res.error).toBeUndefined();
    expect(res.nodes).toEqual([
      {
        client_id: 'c-en1',
        role: 'entry',
        hop_index: 0,
        listen_port: 0,
        connect_ip: '',
        protocol: '',
        strategy: 'fifo',
        priority: 100,
      },
      {
        client_id: 'c-en2',
        role: 'entry',
        hop_index: 0,
        listen_port: 0,
        connect_ip: '',
        protocol: '',
        strategy: 'best_rtt',
        priority: 100,
      },
      {
        client_id: 'c-ex1',
        role: 'exit',
        hop_index: 1,
        listen_port: 31000,
        connect_ip: '',
        protocol: '',
        strategy: 'fifo',
        priority: 100,
      },
    ]);
  });

  it('parsePortRangeSet 与 intersectEntryPortRanges 与后端语义严格对齐', () => {
    expect(parsePortRangeSet('')).toEqual({ unrestricted: true, ranges: [] });
    expect(parsePortRangeSet('20000-20010,10000-10005,10006-10010')).toEqual({
      unrestricted: false,
      ranges: [
        { start: 10000, end: 10010 },
        { start: 20000, end: 20010 },
      ],
    });
    expect(parsePortRangeSet('0-100')).toBeNull();
    expect(parsePortRangeSet('20000-10000')).toBeNull();
    expect(parsePortRangeSet('10000-20000,')).toBeNull();
    expect(parsePortRangeSet('abc')).toBeNull();

    expect(intersectEntryPortRanges([])).toEqual({
      hasIntersection: true,
      formatted: '10000-60000',
    });
    expect(intersectEntryPortRanges(['', '   '])).toEqual({
      hasIntersection: true,
      formatted: '10000-60000',
    });
    expect(intersectEntryPortRanges(['20000-20020', '20010-20030'])).toEqual({
      hasIntersection: true,
      formatted: '20010-20020',
    });
    expect(intersectEntryPortRanges(['10000-10010', '20000-20010'])).toEqual({
      hasIntersection: false,
      formatted: '',
    });
    expect(intersectEntryPortRanges(['10000-20000', 'bad-range'])).toEqual({
      hasIntersection: false,
      formatted: '',
      invalidIndex: 1,
    });
    // 前两项无交集时仍须继续校验第 3 项，不能掩盖后续非法格式
    expect(intersectEntryPortRanges(['10000-10010', '20000-20010', 'bad-range'])).toEqual({
      hasIntersection: false,
      formatted: '',
      invalidIndex: 2,
    });
  });

  it('formatBindEndpoint 正确为 IPv6 地址加方括号', () => {
    expect(formatBindEndpoint('127.0.0.1', 29010)).toBe('127.0.0.1:29010');
    expect(formatBindEndpoint('::1', 29010)).toBe('[::1]:29010');
    expect(formatBindEndpoint('[::1]', 29010)).toBe('[::1]:29010');
    expect(formatBindEndpoint('', 29010)).toBe('默认:29010');
  });

  it('summarizeDiagnoseByEntry 按入口独立估算延迟且容忍主备双出口单边失败', () => {
    const res = summarizeDiagnoseByEntry({
      tunnel_id: 1,
      request_id: 10,
      target_addr: '93.184.216.34:443',
      nodes: [
        {
          client_id: 'en-a',
          client_name: 'entry-a',
          role: 'entry',
          hop_index: 0,
          status: 'failed', // 备出口不可达但主出口可达
          message: '部分探测失败',
          results: [
            { node_id: 11, addr: '10.0.0.1:30001', ok: true, rtt_ms: 12 },
            { node_id: 12, addr: '10.0.0.2:30002', ok: false, error: 'timeout' },
          ],
        },
        {
          client_id: 'en-b',
          client_name: 'entry-b',
          role: 'entry',
          hop_index: 0,
          status: 'offline',
          message: '节点离线',
          results: [],
        },
        {
          client_id: 'ex-1',
          client_name: 'exit-1',
          role: 'exit',
          hop_index: 1,
          status: 'ok',
          message: '探测正常',
          results: [{ node_id: 11, addr: '93.184.216.34:443', ok: true, rtt_ms: 25 }],
        },
        {
          client_id: 'ex-2',
          client_name: 'exit-2',
          role: 'exit',
          hop_index: 1,
          status: 'offline',
          message: '节点离线',
          results: [],
        },
      ],
    });
    expect(res).toEqual([
      {
        clientId: 'en-a',
        clientName: 'entry-a',
        ok: true,
        totalRttMs: 37,
        exitNodeId: 11,
        exitClientName: 'exit-1',
        preferredFallback: false,
      },
      { clientId: 'en-b', clientName: 'entry-b', ok: false, totalRttMs: null },
    ]);
  });

  it('summarizeDiagnoseByEntry 按真实拓扑边求端到端延迟，不跨出口拼凑且联动优先出口与回落', () => {
    // 复现真实双出口场景：bj4 -> bgw(44ms) + bgw->目标(138ms) = 182ms；
    // bj4 -> hk-local(43ms) + hk-local->目标(164ms) = 207ms；绝不可拼成 43+138=181ms
    const baseDiag = {
      tunnel_id: 2,
      request_id: 20,
      target_addr: '203.0.113.10:443',
      nodes: [
        {
          node_id: 1,
          client_id: 'bj4',
          client_name: '腾讯云-北京4',
          role: 'entry',
          hop_index: 0,
          status: 'ok',
          message: '探测正常',
          results: [
            { node_id: 21, addr: '10.0.0.21:30001', ok: true, rtt_ms: 44 },
            { node_id: 22, addr: '10.0.0.22:30002', ok: true, rtt_ms: 43 },
          ],
        },
        {
          node_id: 21,
          client_id: 'bgw',
          client_name: '野草云-bgw',
          role: 'exit',
          hop_index: 1,
          status: 'ok',
          message: '探测正常',
          results: [
            { node_id: 21, addr: '203.0.113.10:443', ok: false, error: 'timeout' },
            { node_id: 21, addr: '203.0.113.11:443', ok: true, rtt_ms: 138 },
            { node_id: 21, addr: '203.0.113.12:443', ok: true, rtt_ms: 160 },
          ],
        },
        {
          node_id: 22,
          client_id: 'hk-local',
          client_name: '野草云-hk-local',
          role: 'exit',
          hop_index: 1,
          status: 'ok',
          message: '探测正常',
          results: [{ node_id: 22, addr: '203.0.113.10:443', ok: true, rtt_ms: 164 }],
        },
      ],
    };

    // 1. 无优先出口：取真实最短路径 44+138=182ms（经 bgw），不拼成 181ms
    expect(summarizeDiagnoseByEntry(baseDiag)).toEqual([
      {
        clientId: 'bj4',
        clientName: '腾讯云-北京4',
        ok: true,
        totalRttMs: 182,
        exitNodeId: 21,
        exitClientName: '野草云-bgw',
        preferredFallback: false,
      },
    ]);

    // 2. 指定优先出口 hk-local(22)：按优先出口路径展示 43+164=207ms
    expect(
      summarizeDiagnoseByEntry({
        ...baseDiag,
        preferred_exit_node_ids: [22],
      }),
    ).toEqual([
      {
        clientId: 'bj4',
        clientName: '腾讯云-北京4',
        ok: true,
        totalRttMs: 207,
        exitNodeId: 22,
        exitClientName: '野草云-hk-local',
        preferredFallback: false,
      },
    ]);

    // 3. 优先出口 hk-local(22) 到目标不通时，自动回落 bgw(21) 并标记 preferredFallback: true
    expect(
      summarizeDiagnoseByEntry({
        ...baseDiag,
        preferred_exit_node_ids: [22],
        nodes: baseDiag.nodes.map((n) =>
          n.node_id === 22
            ? {
                ...n,
                status: 'failed',
                results: [{ node_id: 22, addr: '203.0.113.10:443', ok: false, error: 'refused' }],
              }
            : n,
        ),
      }),
    ).toEqual([
      {
        clientId: 'bj4',
        clientName: '腾讯云-北京4',
        ok: true,
        totalRttMs: 182,
        exitNodeId: 21,
        exitClientName: '野草云-bgw',
        preferredFallback: true,
      },
    ]);

    // 4. 全部出口不可达时 ok: false，不得输出 preferredFallback: true
    expect(
      summarizeDiagnoseByEntry({
        ...baseDiag,
        preferred_exit_node_ids: [22],
        nodes: baseDiag.nodes.map((n) =>
          n.role === 'exit'
            ? {
                ...n,
                status: 'failed',
                results: [{ node_id: 0, addr: '', ok: false, error: 'no exit listener' }],
              }
            : n,
        ),
      }),
    ).toEqual([
      {
        clientId: 'bj4',
        clientName: '腾讯云-北京4',
        ok: false,
        totalRttMs: null,
      },
    ]);
  });

  it('summarizeDiagnoseByEntry 支持 3 跳 DAG 与老服务端缺 node_id 兼容回落', () => {
    // 3 跳 DAG：en -> mid1(10ms) -> ex1(50ms) -> target(100ms) = 160ms;
    // en -> mid2(20ms) -> ex2(10ms) -> target(40ms) = 70ms（不跨 mid1+ex2 拼出 10+10+40=60ms）
    const res3Hop = summarizeDiagnoseByEntry({
      tunnel_id: 3,
      request_id: 30,
      target_addr: '1.1.1.1:443',
      nodes: [
        {
          node_id: 1,
          client_id: 'en',
          client_name: 'entry',
          role: 'entry',
          hop_index: 0,
          status: 'ok',
          message: 'ok',
          results: [
            { node_id: 10, addr: 'm1:1', ok: true, rtt_ms: 10 },
            { node_id: 11, addr: 'm2:1', ok: true, rtt_ms: 20 },
          ],
        },
        {
          node_id: 10,
          client_id: 'm1',
          client_name: 'mid-1',
          role: 'middle',
          hop_index: 1,
          status: 'ok',
          message: 'ok',
          results: [
            { node_id: 20, addr: 'e1:1', ok: true, rtt_ms: 50 },
            { node_id: 21, addr: 'e2:1', ok: false, error: 'timeout' },
          ],
        },
        {
          node_id: 11,
          client_id: 'm2',
          client_name: 'mid-2',
          role: 'middle',
          hop_index: 1,
          status: 'ok',
          message: 'ok',
          results: [{ node_id: 21, addr: 'e2:1', ok: true, rtt_ms: 10 }],
        },
        {
          node_id: 20,
          client_id: 'e1',
          client_name: 'exit-1',
          role: 'exit',
          hop_index: 2,
          status: 'ok',
          message: 'ok',
          results: [{ node_id: 20, addr: '1.1.1.1:443', ok: true, rtt_ms: 100 }],
        },
        {
          node_id: 21,
          client_id: 'e2',
          client_name: 'exit-2',
          role: 'exit',
          hop_index: 2,
          status: 'ok',
          message: 'ok',
          results: [{ node_id: 21, addr: '1.1.1.1:443', ok: true, rtt_ms: 40 }],
        },
      ],
    });
    expect(res3Hop).toEqual([
      {
        clientId: 'en',
        clientName: 'entry',
        ok: true,
        totalRttMs: 70,
        exitNodeId: 21,
        exitClientName: 'exit-2',
        preferredFallback: false,
      },
    ]);

    // 老服务端 3 跳响应缺少 middle.node_id：安全回落按层最小逻辑，绝不误报链路异常
    const legacy3Hop = summarizeDiagnoseByEntry({
      tunnel_id: 4,
      request_id: 40,
      target_addr: '1.1.1.1:443',
      nodes: [
        {
          client_id: 'en',
          client_name: 'entry',
          role: 'entry',
          hop_index: 0,
          status: 'ok',
          message: 'ok',
          results: [{ node_id: 10, addr: 'm1:1', ok: true, rtt_ms: 10 }],
        },
        {
          client_id: 'm1',
          client_name: 'mid-1',
          role: 'middle',
          hop_index: 1,
          status: 'ok',
          message: 'ok',
          results: [{ node_id: 20, addr: 'e1:1', ok: true, rtt_ms: 15 }],
        },
        {
          client_id: 'e1',
          client_name: 'exit-1',
          role: 'exit',
          hop_index: 2,
          status: 'ok',
          message: 'ok',
          results: [{ node_id: 20, addr: '1.1.1.1:443', ok: true, rtt_ms: 30 }],
        },
      ],
    });
    expect(legacy3Hop).toEqual([
      {
        clientId: 'en',
        clientName: 'entry',
        ok: true,
        totalRttMs: 55,
      },
    ]);
  });

  it('normalizeChain 在 hop 1 含 reverse/auto 时保留入口端口与映射地址，仅全 forward 时归零', () => {
    const revRes = normalizeChain([
      mkNode('entry', 'c-en', {
        listen_port: 27000,
        accessMode: 'mapped',
        extHost: '203.0.113.1',
        extPort: '27001',
      }),
      mkNode('exit', 'c-ex', { connect_mode: 'reverse' }),
    ]);
    expect(revRes.error).toBeUndefined();
    expect(revRes.nodes[0]).toMatchObject({
      client_id: 'c-en',
      listen_port: 27000,
      connect_ip: '203.0.113.1:27001',
    });
    expect(revRes.nodes[1]).toMatchObject({
      client_id: 'c-ex',
      connect_mode: 'reverse',
    });

    const autoRes = normalizeChain([
      mkNode('entry', 'c-en', { listen_port: 27002 }),
      mkNode('exit', 'c-ex', { connect_mode: 'auto' }),
    ]);
    expect(autoRes.error).toBeUndefined();
    expect(autoRes.nodes[0]?.listen_port).toBe(27002);

    const fwdRes = normalizeChain([
      mkNode('entry', 'c-en', {
        listen_port: 27000,
        accessMode: 'mapped',
        extHost: '203.0.113.1',
        extPort: '27001',
      }),
      mkNode('exit', 'c-ex', { connect_mode: 'forward', listen_port: 31000 }),
    ]);
    expect(fwdRes.error).toBeUndefined();
    expect(fwdRes.nodes[0]?.listen_port).toBe(0);
    expect(fwdRes.nodes[0]?.connect_ip).toBe('');
    // 反向出口隐藏的残留映射地址与端口不得阻断保存或透传到后端（A-5 / B-4）
    const revClean = normalizeChain([
      mkNode('entry', 'c-en', { listen_port: 27000 }),
      mkNode('exit', 'c-ex', {
        connect_mode: 'reverse',
        listen_port: 31000,
        accessMode: 'mapped',
        extHost: '',
        extPort: '28888',
      }),
    ]);
    expect(revClean.error).toBeUndefined();
    expect(revClean.nodes[1]).toMatchObject({
      client_id: 'c-ex',
      listen_port: 0,
      connect_ip: '',
      connect_mode: 'reverse',
    });

    // B-1 回归：无入站反向跳板机 middle（下游 exit 为 forward）隐藏残留 extPort 不阻断保存且清空；
    // 若下游 exit 为 reverse，则该 middle 作为反向监听方保留其映射配置
    const jumpMiddleClean = normalizeChain([
      mkNode('entry', 'c-en'),
      mkNode('middle', 'c-mid', {
        hopGroup: 1,
        connect_mode: 'reverse',
        listen_port: 29100,
        accessMode: 'mapped',
        extHost: '',
        extPort: '29999',
      }),
      mkNode('exit', 'c-ex', { connect_mode: 'forward', listen_port: 22000 }),
    ]);
    expect(jumpMiddleClean.error).toBeUndefined();
    expect(jumpMiddleClean.nodes[1]).toMatchObject({
      client_id: 'c-mid',
      listen_port: 0,
      connect_ip: '',
      connect_mode: 'reverse',
    });

    const revListenerMiddle = normalizeChain([
      mkNode('entry', 'c-en'),
      mkNode('middle', 'c-mid', {
        hopGroup: 1,
        connect_mode: 'reverse',
        listen_port: 29100,
        accessMode: 'mapped',
        extHost: '203.0.113.55',
        extPort: '29999',
      }),
      mkNode('exit', 'c-ex', { connect_mode: 'reverse' }),
    ]);
    expect(revListenerMiddle.error).toBeUndefined();
    expect(revListenerMiddle.nodes[1]).toMatchObject({
      client_id: 'c-mid',
      listen_port: 29100,
      connect_ip: '203.0.113.55:29999',
      connect_mode: 'reverse',
    });
  });

  it('deriveHopDirectionPreview 与 isPublicUnicastIp 完整处理 IPv6 规范展开、ipPreference 与共享中继口', () => {
    expect(isPublicUnicastIp('203.0.113.10')).toBe(true);
    expect(isPublicUnicastIp('2606:4700:4700::1111')).toBe(true);
    expect(isPublicUnicastIp('192.168.1.5')).toBe(false);
    expect(isPublicUnicastIp('::ffff:10.0.0.8')).toBe(false);
    expect(isPublicUnicastIp('::ffff:c0a8:0101')).toBe(false);
    expect(isPublicUnicastIp('0:0:0:0:0:ffff:192.168.1.1')).toBe(false);
    expect(isPublicUnicastIp('0:0:0:0:0:0:0:1')).toBe(false);
    expect(isPublicUnicastIp('0100::1')).toBe(false);
    expect(isPublicUnicastIp('fe80::1')).toBe(false);
    expect(relayStatusLabel('running')).toBe('运行中');
    expect(relayStatusLabel('unsupported')).toBe('需升级客户端');
    expect(tunnelStatusSignal('unsupported')).toBe('error');

    const baseClient = {
      id: 'c',
      name: 'c',
      enabled: true,
      online: true,
      remark: '',
      created_at: 0,
      last_online_at: null,
      client_version: '0.10.5',
      hostname: 'h',
      os: 'linux',
      expected_revision: 1,
    };
    const pubEntry = {
      ...baseClient,
      id: 'en',
      public_ipv4: '203.0.113.1',
      relay_enabled: true,
      relay_port: 17200,
      relay_protocol: 'tls',
    };
    const natExit = {
      ...baseClient,
      id: 'ex',
      reported_ips: ['192.168.1.20', '::ffff:172.16.0.5', '::ffff:c0a8:0101'],
    };

    // NAT 出口（仅私网 reported_ips）+ 公网共享口入口 -> auto 推导为 reverse 且复用入口 :17200
    expect(
      deriveHopDirectionPreview({
        connectMode: 'auto',
        downstreamClient: natExit,
        upstreamNodes: [{ client: pubEntry }],
        effectiveProtocol: 'tls',
      }),
    ).toEqual({
      direction: 'reverse',
      listenerUsesSharedRelay: true,
      listenerSharedPort: 17200,
    });

    // ipPreference = 'v4' 且出口仅有 public_ipv6 时，与后端一致推导出 reverse（A-2 / B-2）
    expect(
      deriveHopDirectionPreview({
        connectMode: 'auto',
        downstreamClient: { ...baseClient, id: 'ex-v6', public_ipv6: '2606:4700:4700::1111' },
        upstreamNodes: [{ client: pubEntry }],
        effectiveProtocol: 'tls',
        ipPreference: 'v4',
      }),
    ).toEqual({
      direction: 'reverse',
      listenerUsesSharedRelay: true,
      listenerSharedPort: 17200,
    });

    // 双方均无可达地址 -> unresolved
    expect(
      deriveHopDirectionPreview({
        connectMode: 'auto',
        downstreamClient: natExit,
        upstreamNodes: [{ client: { ...baseClient, id: 'nat-en', reported_ips: ['10.0.0.2'] } }],
        effectiveProtocol: 'tls',
      }),
    ).toEqual({
      direction: 'unresolved',
      listenerUsesSharedRelay: false,
      listenerSharedPort: 0,
    });
  });
});
