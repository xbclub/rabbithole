import type {
  DirectTunnelNodeInput,
  DirectTunnelNodeView,
  TunnelDiagnoseResult,
} from '@/api/rabbithole';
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

export interface PortInterval {
  start: number;
  end: number;
}

export interface ParsedPortRangeSet {
  unrestricted: boolean;
  ranges: PortInterval[];
}

const DEFAULT_AUTO_INTERVAL: PortInterval = { start: 10000, end: 60000 };

/**
 * 与后端 `rh_core::net::PortRangeSet::parse` 语义对齐：
 * - 空串 / 纯空白表示无限制（自动分配回落 `10000-60000`）；
 * - 支持逗号分隔的单端口或区间（1..=65535），自动排序并合并重叠/相邻段；
 * - 含非法字符、端口 0、越界、逆序或空段（含尾逗号）返回 `null`。
 */
export function parsePortRangeSet(raw?: string): ParsedPortRangeSet | null {
  const trimmed = (raw ?? '').trim();
  if (!trimmed) {
    return { unrestricted: true, ranges: [] };
  }
  const parts = trimmed.split(',');
  const parsed: PortInterval[] = [];
  for (const partRaw of parts) {
    const part = partRaw.trim();
    if (!part) return null;
    const dashIdx = part.indexOf('-');
    let start: number;
    let end: number;
    if (dashIdx !== -1) {
      const a = part.slice(0, dashIdx).trim();
      const b = part.slice(dashIdx + 1).trim();
      if (!/^\d+$/.test(a) || !/^\d+$/.test(b)) return null;
      start = Number(a);
      end = Number(b);
      if (start < 1 || end > 65535 || start > end) return null;
    } else {
      if (!/^\d+$/.test(part)) return null;
      start = Number(part);
      end = start;
      if (start < 1 || start > 65535) return null;
    }
    parsed.push({ start, end });
  }
  parsed.sort((a, b) => a.start - b.start || a.end - b.end);
  const merged: PortInterval[] = [];
  for (const r of parsed) {
    const last = merged[merged.length - 1];
    if (last && r.start <= last.end + 1) {
      if (r.end > last.end) last.end = r.end;
    } else {
      merged.push({ ...r });
    }
  }
  return { unrestricted: false, ranges: merged };
}

function intersectIntervals(a: PortInterval[], b: PortInterval[]): PortInterval[] {
  const out: PortInterval[] = [];
  let i = 0;
  let j = 0;
  while (i < a.length && j < b.length) {
    const start = Math.max(a[i].start, b[j].start);
    const end = Math.min(a[i].end, b[j].end);
    if (start <= end) out.push({ start, end });
    if (a[i].end < b[j].end) i++;
    else j++;
  }
  return out;
}

export function formatPortIntervals(ranges: PortInterval[]): string {
  return ranges.map((r) => (r.start === r.end ? String(r.start) : `${r.start}-${r.end}`)).join(', ');
}

export interface EntryPortIntersection {
  hasIntersection: boolean;
  formatted: string;
  invalidIndex?: number;
}

/**
 * 与后端 `PortRangeSet::intersect_for_auto` 严格对齐：
 * - 空数组或全空串回落 `10000-60000`；
 * - 任一入口 `port_range` 非法返回 `{ hasIntersection: false, formatted: '', invalidIndex }`；
 * - 有效区间无交集返回 `{ hasIntersection: false, formatted: '' }`。
 */
export function intersectEntryPortRanges(
  ranges: Array<string | undefined>,
): EntryPortIntersection {
  if (ranges.length === 0) {
    return { hasIntersection: true, formatted: formatPortIntervals([DEFAULT_AUTO_INTERVAL]) };
  }
  // 先完整校验全部入口格式（防止前两项无交集提前 return 掩盖后续非法 port_range）
  const effectiveList: PortInterval[][] = [];
  for (let idx = 0; idx < ranges.length; idx++) {
    const parsed = parsePortRangeSet(ranges[idx]);
    if (parsed === null) {
      return { hasIntersection: false, formatted: '', invalidIndex: idx };
    }
    effectiveList.push(parsed.unrestricted ? [DEFAULT_AUTO_INTERVAL] : parsed.ranges);
  }
  let acc = effectiveList[0];
  for (let idx = 1; idx < effectiveList.length; idx++) {
    acc = intersectIntervals(acc, effectiveList[idx]);
    if (acc.length === 0) {
      return { hasIntersection: false, formatted: '' };
    }
  }
  return {
    hasIntersection: acc.length > 0,
    formatted: formatPortIntervals(acc),
  };
}

/** 格式化入口监听地址与端口（IPv6 自动加方括号，如 `::1` + `29010` → `[::1]:29010`）。 */
export function formatBindEndpoint(bindAddr: string | undefined, port: number): string {
  const raw = (bindAddr ?? '').trim();
  const host = raw || '默认';
  const clean = host.replace(/^\[+|\]+$/g, '');
  const hostFmt = clean.includes(':') ? `[${clean}]` : host;
  return `${hostFmt}:${port}`;
}

export interface EntryDiagnoseSummary {
  clientId: string;
  clientName: string;
  ok: boolean;
  totalRttMs: number | null;
}

/**
 * 按每个入口节点（`role === 'entry'`）独立估算端到端业务往返延迟（常驻池）：
 * - 下游跳层（`hop_index >= 1`）按层分组，每层取全部成功探测（`ok && typeof rtt_ms === 'number'`）的最小 RTT，
 *   不依赖 `node.status === 'ok'`，避免主备双出口单边宕机误判整条路径不可达；
 * - 每个入口节点独立取自身成功探测最小 RTT，与全部下游层最小 RTT 求和。
 */
export function summarizeDiagnoseByEntry(diag: TunnelDiagnoseResult): EntryDiagnoseSummary[] {
  const nodes = diag.nodes ?? [];
  const entries = nodes.filter((n) => n.role === 'entry');
  if (entries.length === 0) return [];

  // 收集全部下游跳层（hop_index >= 1）的最小成功 RTT
  const downstreamHops = new Map<number, number | null>();
  for (const n of nodes) {
    if (n.role === 'entry') continue;
    if (!downstreamHops.has(n.hop_index)) {
      downstreamHops.set(n.hop_index, null);
    }
    const okRtts = (n.results ?? [])
      .filter((r) => r.ok && typeof r.rtt_ms === 'number')
      .map((r) => r.rtt_ms as number);
    if (okRtts.length > 0) {
      const best = Math.min(...okRtts);
      const prev = downstreamHops.get(n.hop_index);
      downstreamHops.set(n.hop_index, prev === null || prev === undefined ? best : Math.min(prev, best));
    }
  }

  let downstreamOk = true;
  let downstreamSum = 0;
  for (const best of downstreamHops.values()) {
    if (best === null) {
      downstreamOk = false;
      break;
    }
    downstreamSum += best;
  }

  return entries.map((en) => {
    const okRtts = (en.results ?? [])
      .filter((r) => r.ok && typeof r.rtt_ms === 'number')
      .map((r) => r.rtt_ms as number);
    if (!downstreamOk || okRtts.length === 0) {
      return {
        clientId: en.client_id,
        clientName: en.client_name,
        ok: false,
        totalRttMs: null,
      };
    }
    return {
      clientId: en.client_id,
      clientName: en.client_name,
      ok: true,
      totalRttMs: Math.min(...okRtts) + downstreamSum,
    };
  });
}
