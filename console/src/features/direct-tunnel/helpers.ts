import type { DirectTunnelNodeInput, DirectTunnelNodeView } from '@/api/rabbithole';
import type { RhSignal } from '@/components/status-badge';

/** 后端 DEFAULT_HOP_TTL - 1，最大允许的串行中转层数。 */
export const MAX_MIDDLE_HOPS = 7;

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

/**
 * 将后端持久化的 `connect_ip` 拆分为前端两栏输入（外部接入地址 / 外部接入端口）。
 * 兼容：空串、纯 IPv4、裸 IPv6（如 `2001:db8::8080`）、`[IPv6]`、`IPv4:port`、`[IPv6]:port`、`domain:port`。
 */
export function splitConnectEndpoint(raw?: string): { host: string; port: string } {
  const trimmed = (raw ?? '').trim();
  if (!trimmed) return { host: '', port: '' };

  if (trimmed.startsWith('[')) {
    const closeIdx = trimmed.indexOf(']');
    if (closeIdx > 1) {
      const inner = trimmed.slice(1, closeIdx);
      const rest = trimmed.slice(closeIdx + 1);
      if (rest.startsWith(':')) {
        return { host: inner, port: rest.slice(1) };
      }
      return { host: inner, port: '' };
    }
    return { host: trimmed, port: '' };
  }

  // 多个冒号视为裸 IPv6 地址（不含外部端口），避免把末段当端口误拆
  const firstColon = trimmed.indexOf(':');
  const lastColon = trimmed.lastIndexOf(':');
  if (firstColon !== -1 && firstColon === lastColon) {
    const host = trimmed.slice(0, lastColon).trim();
    const port = trimmed.slice(lastColon + 1).trim();
    if (/^\d+$/.test(port)) {
      return { host, port };
    }
  }
  return { host: trimmed, port: '' };
}

/**
 * 将前端「外部接入地址 + 外部接入端口」两栏合并为后端 `connect_ip`。
 * - 自动剥离用户手填 IPv6 的首尾方括号，避免拼出双括号 `[[::1]]:28888`；
 * - 若填写了外部端口但留空外部地址，显式返回校验错误，不静默丢弃端口或生成非法 `:28888`。
 */
export function joinConnectEndpoint(
  hostRaw: string,
  portRaw: string,
): { value: string; error?: string } {
  const cleanHost = hostRaw.trim().replace(/^\[+|\]+$/g, '');
  const cleanPort = portRaw.trim();

  if (!cleanHost && !cleanPort) {
    return { value: '' };
  }
  if (cleanPort && !cleanHost) {
    return { value: '', error: '填写外部接入端口时，外部接入 IP 或域名不能为空' };
  }
  if (/\s/.test(cleanHost)) {
    return { value: '', error: '外部接入地址不能包含空白字符' };
  }
  if (cleanPort) {
    if (!/^\d+$/.test(cleanPort)) {
      return { value: '', error: '外部接入端口必须为 1–65535 的正整数' };
    }
    const num = Number(cleanPort);
    if (!Number.isInteger(num) || num < 1 || num > 65535) {
      return { value: '', error: '外部接入端口须在 1–65535 范围内' };
    }
    const value = cleanHost.includes(':') ? `[${cleanHost}]:${num}` : `${cleanHost}:${num}`;
    return { value };
  }
  return { value: cleanHost };
}

export interface TunnelFormNode extends DirectTunnelNodeInput {
  _key: string;
  /** 中转节点的同层分组号：加载既有隧道时同 `hop_index` 共享同一 `hopGroup`，防止同层冗余中继被拍扁。 */
  hopGroup: number;
  /** 接入方式：直连节点自身 IP 或经外部端口映射 / 自定义地址接入。 */
  accessMode: 'direct' | 'mapped';
  extHost: string;
  extPort: string;
}

/**
 * 将表单节点数组整理为后端要求的 `DirectTunnelNodeInput[]`：
 * - entry 统一 `hop_index = 0, listen_port = 0, connect_ip = ""`；
 * - middle 按唯一 `hopGroup` 出现顺序紧凑重编 `1..=L`（同层多中继保持相同 `hop_index`，不拍扁、不轮换密钥），
 *   且层数不超过 `MAX_MIDDLE_HOPS`（7 层）；
 * - exit 统一落 `L + 1`；
 * - `accessMode === 'direct'` 强制清空 `connect_ip`；`accessMode === 'mapped'` 校验并合并 `extHost`/`extPort`。
 */
export function normalizeChain(raw: TunnelFormNode[]): {
  nodes: DirectTunnelNodeInput[];
  error?: string;
} {
  const entries = raw.filter((n) => n.role === 'entry');
  const middles = raw.filter((n) => n.role === 'middle');
  const exits = raw.filter((n) => n.role === 'exit');

  // 按唯一 hopGroup 保持同层冗余关系并紧凑重编 1..=L
  const groupOrder: number[] = [];
  for (const m of middles) {
    if (!groupOrder.includes(m.hopGroup)) {
      groupOrder.push(m.hopGroup);
    }
  }
  if (groupOrder.length > MAX_MIDDLE_HOPS) {
    return { nodes: [], error: `中转层数不能超过 ${MAX_MIDDLE_HOPS} 层` };
  }
  const groupToHop = new Map<number, number>();
  groupOrder.forEach((g, idx) => groupToHop.set(g, idx + 1));
  const exitHop = groupOrder.length + 1;

  const out: DirectTunnelNodeInput[] = [];
  for (const n of entries) {
    out.push({
      client_id: n.client_id,
      role: 'entry',
      hop_index: 0,
      listen_port: 0,
      connect_ip: '',
      protocol: n.protocol ?? '',
      strategy: n.strategy ?? 'fifo',
      priority: n.priority ?? 100,
    });
  }

  const resolveRelay = (n: TunnelFormNode, hopIndex: number): DirectTunnelNodeInput | string => {
    let connectIp = '';
    if (n.accessMode === 'mapped') {
      const joined = joinConnectEndpoint(n.extHost, n.extPort);
      if (joined.error) return joined.error;
      connectIp = joined.value;
    }
    return {
      client_id: n.client_id,
      role: n.role,
      hop_index: hopIndex,
      listen_port: n.listen_port ?? 0,
      connect_ip: connectIp,
      protocol: n.protocol ?? '',
      strategy: n.strategy ?? 'fifo',
      priority: n.priority ?? 100,
    };
  };

  for (const m of middles) {
    const built = resolveRelay(m, groupToHop.get(m.hopGroup) ?? 1);
    if (typeof built === 'string') return { nodes: [], error: built };
    out.push(built);
  }
  for (const ex of exits) {
    const built = resolveRelay(ex, exitHop);
    if (typeof built === 'string') return { nodes: [], error: built };
    out.push(built);
  }
  return { nodes: out };
}

/** 格式化节点在列表流向条中的外部接入描述（有 `connect_ip` 时显式提示映射路径）。 */
export function formatNodeEndpointLabel(node: Pick<DirectTunnelNodeView, 'connect_ip' | 'listen_port'>): {
  mapped: boolean;
  dialText: string;
  localPortText: string;
} {
  const localPortText = node.listen_port > 0 ? `:${node.listen_port}` : ':自动分配';
  const raw = (node.connect_ip ?? '').trim();
  if (!raw) {
    return { mapped: false, dialText: localPortText, localPortText };
  }
  const { host, port } = splitConnectEndpoint(raw);
  const hostDisp = host.includes(':') ? `[${host}]` : host;
  const dialPort = port ? `:${port}` : localPortText;
  return {
    mapped: true,
    dialText: `${hostDisp}${dialPort}`,
    localPortText,
  };
}
