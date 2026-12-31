import { describe, expect, it } from 'vitest';

import {
  MAX_MIDDLE_HOPS,
  formatBindEndpoint,
  formatNodeEndpointLabel,
  intersectEntryPortRanges,
  joinConnectEndpoint,
  normalizeChain,
  parsePortRangeSet,
  parseRemoteAddrs,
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
      { clientId: 'en-a', clientName: 'entry-a', ok: true, totalRttMs: 37 },
      { clientId: 'en-b', clientName: 'entry-b', ok: false, totalRttMs: null },
    ]);
  });
});
