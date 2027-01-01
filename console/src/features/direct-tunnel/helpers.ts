import type {
  ClientRow,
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
  if (status === 'bind_error' || status === 'error' || status === 'unsupported') return 'error';
  return 'off';
}

/** 将客户端共享中继口状态映射为可读中文短标签。 */
export function relayStatusLabel(status?: string): string {
  switch (status) {
    case 'running':
      return '运行中';
    case 'pending':
      return '待同步';
    case 'bind_error':
      return '端口冲突';
    case 'unsupported':
      return '需升级客户端';
    case 'error':
      return '异常';
    default:
      return '已停用';
  }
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
 * - entry 统一 `hop_index = 0`；只要 `hop 1`（首个中转层或无中转时的出口层）包含 `reverse` 或 `auto`，
 *   即保留用户在 entry 上填写的 `listen_port` 与外部映射 `connect_ip`（绝不静默清空）；
 *   仅明确全部 `hop 1` 为 `forward` 时才将 entry 的 `listen_port` / `connect_ip` 归零；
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

  const hop1Nodes =
    groupOrder.length > 0 ? middles.filter((m) => m.hopGroup === groupOrder[0]) : exits;
  const hop1MayReverse = hop1Nodes.some(
    (n) => n.connect_mode === 'reverse' || n.connect_mode === 'auto',
  );

  const out: DirectTunnelNodeInput[] = [];
  for (const n of entries) {
    let entryListenPort = 0;
    let entryConnectIp = '';
    if (hop1MayReverse) {
      entryListenPort = n.listen_port ?? 0;
      if (n.accessMode === 'mapped') {
        const joined = joinConnectEndpoint(n.extHost, n.extPort);
        if (joined.error) return { nodes: [], error: joined.error };
        entryConnectIp = joined.value;
      }
    }
    out.push({
      client_id: n.client_id,
      role: 'entry',
      hop_index: 0,
      listen_port: entryListenPort,
      connect_ip: entryConnectIp,
      protocol: n.protocol ?? '',
      strategy: n.strategy ?? 'fifo',
      priority: n.priority ?? 100,
    });
  }

  const tierMayReverse = (targetHop: number): boolean => {
    const tierNodes =
      targetHop === exitHop
        ? exits
        : middles.filter((m) => (groupToHop.get(m.hopGroup) ?? 1) === targetHop);
    return tierNodes.some((x) => x.connect_mode === 'reverse' || x.connect_mode === 'auto');
  };

  const resolveRelay = (n: TunnelFormNode, hopIndex: number): DirectTunnelNodeInput | string => {
    // 非监听纯反向节点（反向出口，或下一跳无 reverse/auto 的反向跳板机 middle）不监听入站端口且不作为拨号目标，
    // 忽略并清空残留/隐藏的监听端口与映射地址，避免隐藏字段阻断保存或污染落库。
    const isNonListeningReverse =
      n.connect_mode === 'reverse' && (n.role === 'exit' || !tierMayReverse(hopIndex + 1));
    if (isNonListeningReverse) {
      return {
        client_id: n.client_id,
        role: n.role,
        hop_index: hopIndex,
        listen_port: 0,
        connect_ip: '',
        protocol: n.protocol ?? '',
        strategy: n.strategy ?? 'fifo',
        priority: n.priority ?? 100,
        connect_mode: 'reverse',
      };
    }
    let connectIp = '';
    if (n.accessMode === 'mapped') {
      const joined = joinConnectEndpoint(n.extHost, n.extPort);
      if (joined.error) return joined.error;
      connectIp = joined.value;
    }
    const base: DirectTunnelNodeInput = {
      client_id: n.client_id,
      role: n.role,
      hop_index: hopIndex,
      listen_port: n.listen_port ?? 0,
      connect_ip: connectIp,
      protocol: n.protocol ?? '',
      strategy: n.strategy ?? 'fifo',
      priority: n.priority ?? 100,
    };
    if (n.connect_mode) {
      base.connect_mode = n.connect_mode;
    }
    return base;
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

function parseIpv4Octets(raw: string): [number, number, number, number] | null {
  const m = /^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})$/.exec(raw);
  if (!m) return null;
  const o: [number, number, number, number] = [
    Number(m[1]),
    Number(m[2]),
    Number(m[3]),
    Number(m[4]),
  ];
  return o.every((n) => n >= 0 && n <= 255) ? o : null;
}

function isPublicIpv4Octets(o: [number, number, number, number]): boolean {
  return !(
    o[0] === 0 ||
    o[0] === 10 ||
    (o[0] === 100 && (o[1] & 0xc0) === 64) ||
    o[0] === 127 ||
    (o[0] === 169 && o[1] === 254) ||
    (o[0] === 172 && (o[1] & 0xf0) === 16) ||
    (o[0] === 192 && o[1] === 0 && o[2] === 0) ||
    (o[0] === 192 && o[1] === 168) ||
    (o[0] === 198 && (o[1] === 18 || o[1] === 19)) ||
    o[0] >= 224
  );
}

function parseIpv6Hextets(raw: string): number[] | null {
  if (!raw.includes(':')) return null;
  const halves = raw.split('::');
  if (halves.length > 2) return null;

  const parseSide = (side: string, allowTrailingV4: boolean): number[] | null => {
    if (!side) return [];
    const parts = side.split(':');
    const out: number[] = [];
    for (let i = 0; i < parts.length; i++) {
      const p = parts[i];
      if (allowTrailingV4 && i === parts.length - 1 && p.includes('.')) {
        const v4 = parseIpv4Octets(p);
        if (!v4) return null;
        out.push((v4[0] << 8) | v4[1], (v4[2] << 8) | v4[3]);
      } else {
        if (!/^[0-9a-f]{1,4}$/.test(p)) return null;
        out.push(Number.parseInt(p, 16));
      }
    }
    return out;
  };

  if (halves.length === 1) {
    const segs = parseSide(halves[0], true);
    return segs && segs.length === 8 ? segs : null;
  }
  const left = parseSide(halves[0], false);
  const right = parseSide(halves[1], true);
  if (!left || !right) return null;
  const fill = 8 - left.length - right.length;
  if (fill < 1) return null;
  return [...left, ...Array.from({ length: fill }, () => 0), ...right];
}

/**
 * 与后端 `is_public_unicast_ip` 对齐的公网单播 IP 判定（供前端 `auto` 建链方向实时预览）。
 * 完整展开 IPv6（含十六进制/点分十进制 IPv4-mapped IPv6 与非规范写法），与 Rust `IpAddr::to_canonical()` 对齐。
 */
export function isPublicUnicastIp(raw: string): boolean {
  const ip = raw.trim().toLowerCase().replace(/^\[+|\]+$/g, '');
  if (!ip) return false;
  const v4 = parseIpv4Octets(ip);
  if (v4) return isPublicIpv4Octets(v4);

  const s = parseIpv6Hextets(ip);
  if (!s) return false;
  // IPv4-mapped IPv6 (::ffff:0:0/96) 归一化为 IPv4
  if (
    s[0] === 0 &&
    s[1] === 0 &&
    s[2] === 0 &&
    s[3] === 0 &&
    s[4] === 0 &&
    s[5] === 0xffff
  ) {
    return isPublicIpv4Octets([(s[6] >> 8) & 0xff, s[6] & 0xff, (s[7] >> 8) & 0xff, s[7] & 0xff]);
  }
  const allZero7 = s.slice(0, 7).every((x) => x === 0);
  if (allZero7 && (s[7] === 0 || s[7] === 1)) return false; // :: / ::1
  if ((s[0] & 0xff00) === 0xff00) return false; // ff00::/8 multicast
  if ((s[0] & 0xfe00) === 0xfc00) return false; // fc00::/7 ULA
  if ((s[0] & 0xffc0) === 0xfe80) return false; // fe80::/10 link-local
  if (s[0] === 0x0100 && s[1] === 0 && s[2] === 0 && s[3] === 0) return false; // 100::/64 discard
  if (s[0] === 0x2001 && s[1] === 0x0db8) return false; // 2001:db8::/32 doc
  return true;
}

function clientMatchesSharedRelay(client: ClientRow | undefined, effectiveProtocol: string): boolean {
  if (!client || !client.relay_enabled || !client.relay_port || client.relay_port <= 0) {
    return false;
  }
  return (client.relay_protocol || 'tls').toLowerCase() === effectiveProtocol.toLowerCase();
}

function hasAutoReachableEndpoint(
  client: ClientRow | undefined,
  connectIp: string | undefined,
  canUseShared: boolean,
  ipPreference: string,
): boolean {
  if ((connectIp ?? '').trim()) return true;
  if (!client) return false;
  if (canUseShared && (client.relay_external_addr ?? '').trim()) return true;
  const pref = (ipPreference || 'auto').toLowerCase();
  const hasV4 =
    Boolean((client.public_ipv4 ?? '').trim()) ||
    (client.reported_ips ?? []).some(
      (ip) => parseIpv4Octets(ip.trim()) !== null && isPublicUnicastIp(ip),
    );
  const hasV6 =
    Boolean((client.public_ipv6 ?? '').trim()) ||
    (client.reported_ips ?? []).some(
      (ip) => parseIpv4Octets(ip.trim()) === null && isPublicUnicastIp(ip),
    );
  const hasIntra = Boolean((client.intranet_ip ?? '').trim());
  if (pref === 'v4') return hasV4 || hasIntra;
  if (pref === 'v6') return hasV6 || hasIntra;
  return hasV4 || hasV6 || hasIntra;
}

export interface HopDirectionPreviewResult {
  direction: 'forward' | 'reverse' | 'unresolved';
  listenerUsesSharedRelay: boolean;
  listenerSharedPort: number;
}

/**
 * 推导单跳（下游 `middle`/`exit` 节点相对上一跳）建链方向与共享中继口命中状态的纯函数预览，
 * 与服务端 `validate_and_prepare_tunnel` 及 `ip_preference` 地址族语义保持一致。
 */
export function deriveHopDirectionPreview(params: {
  connectMode?: string;
  downstreamClient?: ClientRow;
  downstreamConnectIp?: string;
  upstreamNodes: Array<{ client?: ClientRow; connectIp?: string }>;
  effectiveProtocol: string;
  ipPreference?: string;
}): HopDirectionPreviewResult {
  const mode = (params.connectMode || 'forward').toLowerCase();
  const ipPref = params.ipPreference || 'auto';
  const downShared = clientMatchesSharedRelay(params.downstreamClient, params.effectiveProtocol);
  const allUpShared =
    params.upstreamNodes.length > 0 &&
    params.upstreamNodes.every((u) => clientMatchesSharedRelay(u.client, params.effectiveProtocol));

  if (mode === 'forward') {
    return {
      direction: 'forward',
      listenerUsesSharedRelay: downShared,
      listenerSharedPort: downShared ? (params.downstreamClient?.relay_port ?? 0) : 0,
    };
  }
  if (mode === 'reverse') {
    return {
      direction: 'reverse',
      listenerUsesSharedRelay: allUpShared,
      listenerSharedPort: allUpShared ? (params.upstreamNodes[0]?.client?.relay_port ?? 0) : 0,
    };
  }

  // auto：优先检查下游正向可达，否则检查全部上一跳反向可达
  if (
    hasAutoReachableEndpoint(params.downstreamClient, params.downstreamConnectIp, downShared, ipPref)
  ) {
    return {
      direction: 'forward',
      listenerUsesSharedRelay: downShared,
      listenerSharedPort: downShared ? (params.downstreamClient?.relay_port ?? 0) : 0,
    };
  }
  const allUpReachable =
    params.upstreamNodes.length > 0 &&
    params.upstreamNodes.every((u) =>
      hasAutoReachableEndpoint(
        u.client,
        u.connectIp,
        clientMatchesSharedRelay(u.client, params.effectiveProtocol),
        ipPref,
      ),
    );
  if (allUpReachable) {
    return {
      direction: 'reverse',
      listenerUsesSharedRelay: allUpShared,
      listenerSharedPort: allUpShared ? (params.upstreamNodes[0]?.client?.relay_port ?? 0) : 0,
    };
  }
  return {
    direction: 'unresolved',
    listenerUsesSharedRelay: false,
    listenerSharedPort: 0,
  };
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
  exitNodeId?: number;
  exitClientName?: string;
  preferredFallback?: boolean;
}

function resolveDiagnoseNodeId(node: TunnelDiagnoseResult['nodes'][number]): number | undefined {
  if (typeof node.node_id === 'number' && node.node_id > 0) {
    return node.node_id;
  }
  if (node.role === 'exit') {
    for (const r of node.results ?? []) {
      if (typeof r.node_id === 'number' && r.node_id > 0) {
        return r.node_id;
      }
    }
  }
  return undefined;
}

function summarizeDiagnoseLegacyByHop(diag: TunnelDiagnoseResult): EntryDiagnoseSummary[] {
  const nodes = diag.nodes ?? [];
  const entries = nodes.filter((n) => n.role === 'entry');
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
      downstreamHops.set(
        n.hop_index,
        prev === null || prev === undefined ? best : Math.min(prev, best),
      );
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

/**
 * 按每个入口节点（`role === 'entry'`）沿真实拓扑有向边估算端到端业务往返延迟（常驻池）：
 * - 通过 `node_id` 构建真实有向无环图（DAG），自底向上按节点数组下标求解各入口到各可达出口的最短真实路径，
 *   杜绝跨不同出口拼凑不存在的延迟（如将 A->出口2 与 出口1->目标 错误相加）；
 * - 若诊断响应携带 `preferred_exit_node_ids`，按顺位选用首个完整可达的优先出口路径；
 *   若全部优先出口均不可达但存在其他可达出口，自动回落最短备出口路径并标记 `preferredFallback: true`；
 * - 兼容老服务端 3+ 跳缺少 `middle.node_id` 的响应，自动安全回落旧按层求最小逻辑零回归。
 */
export function summarizeDiagnoseByEntry(diag: TunnelDiagnoseResult): EntryDiagnoseSummary[] {
  const nodes = diag.nodes ?? [];
  const entriesWithIdx = nodes
    .map((node, index) => ({ node, index }))
    .filter((item) => item.node.role === 'entry');
  if (entriesWithIdx.length === 0) return [];

  // 老服务端 3+ 跳响应缺少 middle.node_id 时回落旧逻辑，避免将健康链路误判为异常
  const hasLegacyMiddleWithoutId = nodes.some(
    (n) => n.role === 'middle' && resolveDiagnoseNodeId(n) === undefined,
  );
  if (hasLegacyMiddleWithoutId) {
    return summarizeDiagnoseLegacyByHop(diag);
  }

  const nodeIndexById = new Map<number, number>();
  for (let i = 0; i < nodes.length; i++) {
    const n = nodes[i];
    if (n.role === 'entry') continue;
    const nid = resolveDiagnoseNodeId(n);
    if (nid !== undefined) {
      nodeIndexById.set(nid, i);
    }
  }

  type ExitReach = { totalRttMs: number; exitClientName: string };
  const bestToExit: Array<Map<number, ExitReach>> = nodes.map(() => new Map());

  // 1. 出口节点底座：对全部成功探测目标取最小 RTT
  for (let i = 0; i < nodes.length; i++) {
    const n = nodes[i];
    if (n.role !== 'exit') continue;
    const exitId = resolveDiagnoseNodeId(n);
    if (exitId === undefined) continue;
    const okRtts = (n.results ?? [])
      .filter((r) => r.ok && typeof r.rtt_ms === 'number')
      .map((r) => r.rtt_ms as number);
    if (okRtts.length > 0) {
      bestToExit[i].set(exitId, {
        totalRttMs: Math.min(...okRtts),
        exitClientName: n.client_name,
      });
    }
  }

  // 2. 非出口节点按 hop_index 降序自底向上转移（严格要求下游 hop_index > 当前 hop_index）
  const nonExitIndices = nodes
    .map((n, i) => ({ hop: n.hop_index, role: n.role, index: i }))
    .filter((item) => item.role !== 'exit')
    .sort((a, b) => b.hop - a.hop);

  for (const { index: uIdx } of nonExitIndices) {
    const u = nodes[uIdx];
    const targetMap = bestToExit[uIdx];
    for (const r of u.results ?? []) {
      if (!r.ok || typeof r.rtt_ms !== 'number' || typeof r.node_id !== 'number' || r.node_id <= 0) {
        continue;
      }
      const vIdx = nodeIndexById.get(r.node_id);
      if (vIdx === undefined || nodes[vIdx].hop_index <= u.hop_index) {
        continue;
      }
      for (const [exitId, tail] of bestToExit[vIdx]) {
        const cand = r.rtt_ms + tail.totalRttMs;
        const prev = targetMap.get(exitId);
        if (prev === undefined || cand < prev.totalRttMs) {
          targetMap.set(exitId, {
            totalRttMs: cand,
            exitClientName: tail.exitClientName,
          });
        }
      }
    }
  }

  const preferredExitIds = (diag.preferred_exit_node_ids ?? []).filter(
    (id) => typeof id === 'number' && id > 0,
  );

  return entriesWithIdx.map(({ node: en, index: enIdx }) => {
    const reach = bestToExit[enIdx];
    if (reach.size === 0) {
      return {
        clientId: en.client_id,
        clientName: en.client_name,
        ok: false,
        totalRttMs: null,
      };
    }

    if (preferredExitIds.length > 0) {
      for (const prefId of preferredExitIds) {
        const hit = reach.get(prefId);
        if (hit !== undefined) {
          return {
            clientId: en.client_id,
            clientName: en.client_name,
            ok: true,
            totalRttMs: hit.totalRttMs,
            exitNodeId: prefId,
            exitClientName: hit.exitClientName,
            preferredFallback: false,
          };
        }
      }
    }

    let bestExitId: number | undefined;
    let bestReach: ExitReach | undefined;
    for (const [exitId, info] of reach) {
      if (bestReach === undefined || info.totalRttMs < bestReach.totalRttMs) {
        bestExitId = exitId;
        bestReach = info;
      }
    }

    return {
      clientId: en.client_id,
      clientName: en.client_name,
      ok: true,
      totalRttMs: bestReach!.totalRttMs,
      exitNodeId: bestExitId,
      exitClientName: bestReach!.exitClientName,
      preferredFallback: preferredExitIds.length > 0,
    };
  });
}
