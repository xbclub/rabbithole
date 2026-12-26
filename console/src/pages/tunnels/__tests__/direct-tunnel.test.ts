import { describe, expect, it } from 'vitest';

import { parseRemoteAddrs, tunnelStatusSignal } from '@/features/direct-tunnel/helpers';
import { NAV_GROUPS, ROUTES, TUNNEL_HUB_PATHS } from '@/router/paths';

describe('Direct Tunnel 路由与辅助函数', () => {
  it('直连隧道与直连转发路径已纳入隧道中枢高亮与命令面板索引', () => {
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
});
