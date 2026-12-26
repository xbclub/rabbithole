import type { RhSignal } from '@/components/status-badge';

/** 将直连隧道/转发运行状态映射为统一遥测徽章信号。 */
export function tunnelStatusSignal(status: string): RhSignal {
  if (status === 'running') return 'ok';
  if (status === 'pending') return 'warn';
  if (status === 'bind_error' || status === 'error') return 'error';
  return 'off';
}

/** 拆分逗号或换行分隔的远端目标地址列表。 */
export function parseRemoteAddrs(raw: string): string[] {
  return raw
    .split(/[\n,]/)
    .map((s) => s.trim())
    .filter(Boolean);
}
