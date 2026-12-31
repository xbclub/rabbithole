import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import {
  Activity,
  AlertTriangle,
  ArrowRight,
  ChevronDown,
  Globe,
  KeyRound,
  Loader2,
  Plus,
  RefreshCw,
  RotateCcw,
  Route,
  Server,
  Shuffle,
  SlidersHorizontal,
  Trash2,
  Waypoints,
} from 'lucide-react';
import { useMemo, useState } from 'react';
import { useSearchParams } from 'react-router';

import {
  createDirectTunnel,
  deleteDirectForward,
  deleteDirectTunnel,
  diagnoseDirectForward,
  disableDirectForward,
  disableDirectTunnel,
  enableDirectForward,
  enableDirectTunnel,
  listClients,
  listDirectForwards,
  listDirectTunnels,
  reallocateDirectForwardPort,
  resetDirectForwardTraffic,
  rotateDirectTunnelSecrets,
  updateDirectTunnel,
} from '@/api/rabbithole';
import type {
  ClientRow,
  DirectForwardRow,
  DirectTunnelNodeView,
  DirectTunnelRow,
  TunnelDiagnoseResult,
  UpsertDirectTunnelPayload,
} from '@/api/rabbithole';
import { ConfirmDialog } from '@/components/confirm-dialog';
import { EmptyState } from '@/components/empty-state';
import { Mono } from '@/components/mono';
import { PageHeader } from '@/components/page-header';
import { TunnelHubLensBar } from '@/components/proxy-list-page';
import { StatusBadge } from '@/components/status-badge';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent, CardHeader } from '@/components/ui/card';
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from '@/components/ui/collapsible';
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from '@/components/ui/dialog';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet';
import { Switch } from '@/components/ui/switch';
import { DirectForwardSheet } from '@/features/direct-tunnel/forward-sheet';
import {
  MAX_MIDDLE_HOPS,
  formatBindEndpoint,
  formatNodeEndpointLabel,
  intersectEntryPortRanges,
  normalizeChain,
  splitConnectEndpoint,
  summarizeDiagnoseByEntry,
  tunnelStatusSignal,
} from '@/features/direct-tunnel/helpers';
import type { TunnelFormNode } from '@/features/direct-tunnel/helpers';
import { feedbackError, feedbackSuccess } from '@/lib/feedback';
import { fmtBytes } from '@/lib/format';
import { qk } from '@/lib/query-keys';
import { cn } from '@/lib/utils';

const INHERIT_PROTO = '__inherit__';
const ALL_TUNNELS = '__all__';

const PROTOCOL_OPTIONS = [
  { value: 'tls', label: 'TLS（默认加密 · 防篡改）' },
  { value: 'quic', label: 'QUIC（UDP 加密）' },
  { value: 'wss', label: 'WSS（WebSocket TLS）' },
  { value: 'ws', label: 'WS（WebSocket）' },
  { value: 'kcp', label: 'KCP（UDP 低延迟）' },
  { value: 'tcp', label: 'TCP（内网直连明文）' },
] as const;

const STRATEGY_OPTIONS = [
  { value: 'fifo', label: '主备优先' },
  { value: 'round', label: '轮询均衡' },
  { value: 'rand', label: '随机分配' },
  { value: 'best_rtt', label: '最低延迟' },
] as const;

let nodeSeq = 1;
let hopGroupSeq = 100;

function makeFormNode(
  role: 'entry' | 'middle' | 'exit',
  clientId = '',
  hopGroup = 0,
): TunnelFormNode {
  return {
    _key: `n-${nodeSeq++}`,
    hopGroup: role === 'middle' ? hopGroup || hopGroupSeq++ : 0,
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
  };
}

function clientIpHint(client?: ClientRow): string {
  if (!client) return '未选择节点';
  return client.public_ipv4 || client.public_ipv6 || client.intranet_ip || '在线自动探测';
}

export default function DirectTunnelsPage({
  initialTab = 'tunnels',
}: {
  initialTab?: 'tunnels' | 'forwards';
}) {
  const queryClient = useQueryClient();
  const [searchParams, setSearchParams] = useSearchParams();
  const urlTunnelParam = searchParams.get('tunnel');
  const parsedTunnelParam = urlTunnelParam ? Number(urlTunnelParam) : NaN;
  const filterTunnelId =
    Number.isInteger(parsedTunnelParam) && parsedTunnelParam > 0 ? parsedTunnelParam : undefined;

  const [activeTab, setActiveTab] = useState<'tunnels' | 'forwards'>(initialTab);

  const tunnelsQ = useQuery({ queryKey: qk.directTunnels, queryFn: listDirectTunnels });
  const clientsQ = useQuery({ queryKey: qk.clients, queryFn: listClients });
  const forwardsQ = useQuery({
    queryKey: qk.directForwards(),
    queryFn: () => listDirectForwards(),
    refetchInterval: 10_000,
  });

  const tunnels = useMemo(() => tunnelsQ.data ?? [], [tunnelsQ.data]);
  const clients = useMemo(() => clientsQ.data ?? [], [clientsQ.data]);
  const allForwards = useMemo(() => forwardsQ.data ?? [], [forwardsQ.data]);
  const clientById = useMemo(() => new Map(clients.map((c) => [c.id, c])), [clients]);

  const forwardsByTunnel = useMemo(() => {
    const map = new Map<number, DirectForwardRow[]>();
    for (const f of allForwards) {
      const list = map.get(f.tunnel_id) ?? [];
      list.push(f);
      map.set(f.tunnel_id, list);
    }
    return map;
  }, [allForwards]);

  const filteredForwards = useMemo(() => {
    if (!filterTunnelId) return allForwards;
    return allForwards.filter((f) => f.tunnel_id === filterTunnelId);
  }, [allForwards, filterTunnelId]);

  // ---------- 隧道抽屉状态 ----------
  const [tunnelSheetOpen, setTunnelSheetOpen] = useState(false);
  const [editingTunnel, setEditingTunnel] = useState<DirectTunnelRow | null>(null);
  const [name, setName] = useState('');
  const [protocol, setProtocol] = useState('tls');
  const [ipPref, setIpPref] = useState('auto');
  const [bandwidthLimit, setBandwidthLimit] = useState('');
  const [useCompression, setUseCompression] = useState(false);
  const [allowPrivateTargets, setAllowPrivateTargets] = useState(false);
  const [enabled, setEnabled] = useState(true);
  const [remark, setRemark] = useState('');
  const [nodes, setNodes] = useState<TunnelFormNode[]>([
    makeFormNode('entry'),
    makeFormNode('exit'),
  ]);
  const [advancedOpen, setAdvancedOpen] = useState(false);
  const [expandedNodes, setExpandedNodes] = useState<Record<string, boolean>>({});

  // ---------- 转发规则抽屉状态 ----------
  const [forwardSheetOpen, setForwardSheetOpen] = useState(false);
  const [editingForward, setEditingForward] = useState<DirectForwardRow | null>(null);
  const [forwardDefaultTunnelId, setForwardDefaultTunnelId] = useState<number | undefined>();

  // ---------- 确认 / 诊断弹窗状态 ----------
  const [deleteTunnelTarget, setDeleteTunnelTarget] = useState<DirectTunnelRow | null>(null);
  const [deleteForwardTarget, setDeleteForwardTarget] = useState<DirectForwardRow | null>(null);
  const [rotateTarget, setRotateTarget] = useState<DirectTunnelRow | null>(null);
  const [diagForward, setDiagForward] = useState<DirectForwardRow | null>(null);
  const [diagResult, setDiagResult] = useState<TunnelDiagnoseResult | null>(null);

  const invalidateAll = () => {
    void queryClient.invalidateQueries({ queryKey: qk.directTunnels });
    void queryClient.invalidateQueries({ queryKey: ['direct-forwards'] });
  };

  // ---------- 隧道变更 ----------
  const saveTunnelMut = useMutation({
    mutationFn: (payload: UpsertDirectTunnelPayload) =>
      editingTunnel ? updateDirectTunnel(editingTunnel.id, payload) : createDirectTunnel(payload),
    onSuccess: () => {
      feedbackSuccess(editingTunnel ? '直连隧道已更新' : '直连隧道已创建');
      setTunnelSheetOpen(false);
      invalidateAll();
    },
    onError: (e: Error) => feedbackError(`保存失败: ${e.message}`),
  });

  const toggleTunnelMut = useMutation({
    mutationFn: ({ id, next }: { id: number; next: boolean }) =>
      next ? enableDirectTunnel(id) : disableDirectTunnel(id),
    onSuccess: invalidateAll,
    onError: (e: Error) => feedbackError(`操作失败: ${e.message}`),
  });

  const deleteTunnelMut = useMutation({
    mutationFn: (id: number) => deleteDirectTunnel(id),
    onSuccess: () => {
      feedbackSuccess('直连隧道已删除');
      setDeleteTunnelTarget(null);
      invalidateAll();
    },
    onError: (e: Error) => feedbackError(`删除失败: ${e.message}`),
  });

  const rotateMut = useMutation({
    mutationFn: (id: number) => rotateDirectTunnelSecrets(id),
    onSuccess: () => {
      feedbackSuccess('已触发零中断双密钥轮换（60s 后自动清理旧密钥）');
      setRotateTarget(null);
      invalidateAll();
    },
    onError: (e: Error) => feedbackError(`轮换失败: ${e.message}`),
  });

  const diagMut = useMutation({
    mutationFn: (forwardId: number) => diagnoseDirectForward(forwardId),
    onSuccess: (res) => setDiagResult(res),
    onError: (e: Error) => feedbackError(`诊断失败: ${e.message}`),
  });

  function openForwardDiagnose(f: DirectForwardRow) {
    setDiagForward(f);
    setDiagResult(null);
    diagMut.mutate(f.id);
  }

  // ---------- 转发规则变更 ----------
  const toggleForwardMut = useMutation({
    mutationFn: ({ id, next }: { id: number; next: boolean }) =>
      next ? enableDirectForward(id) : disableDirectForward(id),
    onSuccess: invalidateAll,
    onError: (e: Error) => feedbackError(`操作失败: ${e.message}`),
  });

  const reallocForwardMut = useMutation({
    mutationFn: (id: number) => reallocateDirectForwardPort(id),
    onSuccess: (row) => {
      feedbackSuccess(`已重新分配端口 :${row.listen_port}`);
      invalidateAll();
    },
    onError: (e: Error) => feedbackError(`重分配失败: ${e.message}`),
  });

  const resetTrafficMut = useMutation({
    mutationFn: (id: number) => resetDirectForwardTraffic(id),
    onSuccess: () => {
      feedbackSuccess('累计流量已清零');
      invalidateAll();
    },
    onError: (e: Error) => feedbackError(`清零失败: ${e.message}`),
  });

  const deleteForwardMut = useMutation({
    mutationFn: (id: number) => deleteDirectForward(id),
    onSuccess: () => {
      feedbackSuccess('转发规则已删除');
      setDeleteForwardTarget(null);
      invalidateAll();
    },
    onError: (e: Error) => feedbackError(`删除失败: ${e.message}`),
  });

  // ---------- 抽屉打开逻辑 ----------
  function openCreateTunnel() {
    setEditingTunnel(null);
    setName('');
    setProtocol('tls');
    setIpPref('auto');
    setBandwidthLimit('');
    setUseCompression(false);
    setAllowPrivateTargets(false);
    setEnabled(true);
    setRemark('');
    setAdvancedOpen(false);
    setExpandedNodes({});
    setNodes([
      makeFormNode('entry', clients[0]?.id ?? ''),
      makeFormNode('exit', clients[1]?.id ?? ''),
    ]);
    setTunnelSheetOpen(true);
  }

  function openEditTunnel(row: DirectTunnelRow) {
    setEditingTunnel(row);
    setName(row.name);
    setProtocol(row.protocol);
    setIpPref(row.ip_preference);
    setBandwidthLimit(row.bandwidth_limit);
    setUseCompression(row.use_compression);
    setAllowPrivateTargets(row.allow_private_targets);
    setEnabled(row.enabled);
    setRemark(row.remark);
    const hasAdv =
      row.ip_preference !== 'auto' ||
      Boolean(row.bandwidth_limit) ||
      row.use_compression ||
      row.allow_private_targets ||
      Boolean(row.remark);
    setAdvancedOpen(hasAdv);

    // 保留同层中转节点的共享 hopGroup，确保同层冗余中继不被拍扁
    const hopToGroup = new Map<number, number>();
    const expanded: Record<string, boolean> = {};
    const sorted = [...row.nodes].sort((a, b) => a.hop_index - b.hop_index || a.priority - b.priority);
    const formNodes: TunnelFormNode[] = sorted.map((n) => {
      const key = `n-${nodeSeq++}`;
      const role = (n.role === 'entry' || n.role === 'middle' ? n.role : 'exit') as
        | 'entry'
        | 'middle'
        | 'exit';
      let group = 0;
      if (role === 'middle') {
        const existing = hopToGroup.get(n.hop_index);
        if (existing !== undefined) {
          group = existing;
        } else {
          group = hopGroupSeq++;
          hopToGroup.set(n.hop_index, group);
        }
      }
      const { host, port } = splitConnectEndpoint(n.connect_ip);
      const hasMapped = Boolean(n.connect_ip && n.connect_ip.trim());
      if (Boolean(n.protocol) || n.priority !== 100) {
        expanded[key] = true;
      }
      return {
        _key: key,
        hopGroup: group,
        accessMode: hasMapped ? 'mapped' : 'direct',
        extHost: host,
        extPort: port,
        client_id: n.client_id,
        role,
        hop_index: n.hop_index,
        listen_port: n.listen_port,
        connect_ip: n.connect_ip,
        protocol: n.protocol,
        strategy: n.strategy,
        priority: n.priority,
      };
    });
    setExpandedNodes(expanded);
    setNodes(formNodes.length > 0 ? formNodes : [makeFormNode('entry'), makeFormNode('exit')]);
    setTunnelSheetOpen(true);
  }

  function openCreateForward(tunnelId?: number) {
    setEditingForward(null);
    setForwardDefaultTunnelId(tunnelId ?? filterTunnelId ?? tunnels[0]?.id);
    setForwardSheetOpen(true);
  }

  function openEditForward(row: DirectForwardRow) {
    setEditingForward(row);
    setForwardDefaultTunnelId(row.tunnel_id);
    setForwardSheetOpen(true);
  }

  function updateFormNode(key: string, patch: Partial<TunnelFormNode>) {
    setNodes((prev) => prev.map((n) => (n._key === key ? { ...n, ...patch } : n)));
  }

  function removeFormNode(key: string) {
    setNodes((prev) => prev.filter((n) => n._key !== key));
  }

  function insertMiddleNode() {
    const uniqueMiddleGroups = new Set(nodes.filter((n) => n.role === 'middle').map((n) => n.hopGroup));
    if (uniqueMiddleGroups.size >= MAX_MIDDLE_HOPS) {
      feedbackError(`最多支持 ${MAX_MIDDLE_HOPS} 层串行中转`);
      return;
    }
    const newMid = makeFormNode('middle', '');
    setNodes((prev) => {
      const firstExitIdx = prev.findIndex((n) => n.role === 'exit');
      if (firstExitIdx === -1) return [...prev, newMid];
      return [...prev.slice(0, firstExitIdx), newMid, ...prev.slice(firstExitIdx)];
    });
  }

  function addEntryNode() {
    setNodes((prev) => {
      const firstEntry = prev.find((n) => n.role === 'entry');
      const newEntry = makeFormNode('entry', '');
      if (firstEntry?.strategy) {
        newEntry.strategy = firstEntry.strategy;
      }
      let lastEntryIdx = -1;
      prev.forEach((n, idx) => {
        if (n.role === 'entry') lastEntryIdx = idx;
      });
      if (lastEntryIdx === -1) return [newEntry, ...prev];
      return [...prev.slice(0, lastEntryIdx + 1), newEntry, ...prev.slice(lastEntryIdx + 1)];
    });
  }

  function addBackupExit() {
    setNodes((prev) => [...prev, makeFormNode('exit', '')]);
  }

  function submitTunnelForm() {
    if (!name.trim()) {
      feedbackError('请输入隧道名称');
      return;
    }
    if (nodes.some((n) => !n.client_id)) {
      feedbackError('请为每个节点选择对应的客户端');
      return;
    }
    const entryCount = nodes.filter((n) => n.role === 'entry').length;
    const exitCount = nodes.filter((n) => n.role === 'exit').length;
    if (entryCount === 0 || exitCount === 0) {
      feedbackError('隧道至少需要 1 个入口节点和 1 个出口节点');
      return;
    }
    const normalized = normalizeChain(nodes);
    if (normalized.error) {
      feedbackError(normalized.error);
      return;
    }
    saveTunnelMut.mutate({
      name: name.trim(),
      enabled,
      protocol,
      ip_preference: ipPref,
      use_compression: useCompression,
      allow_private_targets: allowPrivateTargets,
      bandwidth_limit: bandwidthLimit.trim(),
      remark: remark.trim(),
      nodes: normalized.nodes,
    });
  }

  // ---------- 表单节点分组视图数据 ----------
  const entryNodes = useMemo(() => nodes.filter((n) => n.role === 'entry'), [nodes]);
  const middleNodes = useMemo(() => nodes.filter((n) => n.role === 'middle'), [nodes]);
  const exitNodes = useMemo(() => nodes.filter((n) => n.role === 'exit'), [nodes]);

  const middleDisplayInfo = useMemo(() => {
    const groupOrder: number[] = [];
    const groupCounts = new Map<number, number>();
    for (const m of middleNodes) {
      if (!groupOrder.includes(m.hopGroup)) groupOrder.push(m.hopGroup);
      groupCounts.set(m.hopGroup, (groupCounts.get(m.hopGroup) ?? 0) + 1);
    }
    const groupSeen = new Map<number, number>();
    const info = new Map<string, { tier: number; label: string }>();
    for (const m of middleNodes) {
      const tier = groupOrder.indexOf(m.hopGroup) + 1;
      const totalInTier = groupCounts.get(m.hopGroup) ?? 1;
      const idxInTier = groupSeen.get(m.hopGroup) ?? 0;
      groupSeen.set(m.hopGroup, idxInTier + 1);
      const label =
        totalInTier > 1
          ? `中转 ${tier} · ${idxInTier === 0 ? '主' : totalInTier === 2 ? '备' : `备 ${idxInTier}`}`
          : `中转 ${tier}`;
      info.set(m._key, { tier, label });
    }
    return { tierCount: groupOrder.length, info };
  }, [middleNodes]);

  const showEntryStrategy = exitNodes.length > 1 || middleNodes.length > 1;

  const entryPortCheck = useMemo(() => {
    if (entryNodes.length <= 1) return null;
    const selectedEntries = entryNodes.filter((n) => Boolean(n.client_id));
    if (selectedEntries.length <= 1) return null;
    const intersection = intersectEntryPortRanges(
      selectedEntries.map((n) => clientById.get(n.client_id)?.port_range),
    );
    const invalidClientName =
      intersection.invalidIndex !== undefined
        ? clientById.get(selectedEntries[intersection.invalidIndex]?.client_id ?? '')?.name ?? ''
        : '';
    return { intersection, invalidClientName };
  }, [entryNodes, clientById]);

  const usedClientIdByKey = useMemo(() => {
    const map = new Map<string, string>();
    for (const n of nodes) {
      if (n.client_id) map.set(n.client_id, n._key);
    }
    return map;
  }, [nodes]);

  function isClientTakenByOther(clientId: string, selfKey: string): boolean {
    const owner = usedClientIdByKey.get(clientId);
    return owner !== undefined && owner !== selfKey;
  }

  // ---------- 渲染单条转发规则（隧道内嵌与全量标签共用） ----------
  function renderForwardRow(f: DirectForwardRow, showTunnelBadge: boolean) {
    const entryStatuses = f.entry_statuses ?? [];
    const isMultiEntry = entryStatuses.length > 1;

    return (
      <div
        key={f.id}
        className="flex flex-col gap-2.5 rounded-xl border border-border/70 bg-background/80 px-3.5 py-2.5 sm:flex-row sm:items-center sm:justify-between"
      >
        <div className="min-w-0 space-y-1">
          <div className="flex flex-wrap items-center gap-2">
            <span className="text-sm font-medium text-foreground">{f.name}</span>
            {showTunnelBadge ? (
              <Badge variant="outline" className="rh-mono text-[11px]">
                {f.tunnel_name || `#${f.tunnel_id}`}
              </Badge>
            ) : null}
            <Badge variant="secondary" className="rh-mono text-[10px] uppercase">
              {f.protocol}
            </Badge>
            <StatusBadge
              signal={tunnelStatusSignal(f.runtime_status)}
              text={f.runtime_status}
            />
          </div>
          <div className="flex flex-wrap items-center gap-x-2 gap-y-1 text-xs text-muted-foreground">
            <span>
              入口{' '}
              <Mono className="text-foreground">
                {formatBindEndpoint(f.listen_ip || '默认', f.listen_port)}
              </Mono>
              {f.port_auto ? ' (自动)' : ''}
              {isMultiEntry ? ` · ${entryStatuses.length} 个入口` : ''}
            </span>
            <ArrowRight className="size-3 shrink-0" />
            <Mono className="truncate text-foreground">{f.remote_addrs.join(', ')}</Mono>
            <span className="text-border">|</span>
            <span>
              流量{' '}
              <Mono className="text-foreground">
                {fmtBytes(f.bytes_in)} / {fmtBytes(f.bytes_out)}
              </Mono>
            </span>
            <span>
              连接{' '}
              <Mono className="text-foreground">
                {f.active_conns}
                {f.max_conns > 0 ? `/${f.max_conns}` : ''}
              </Mono>
              {isMultiEntry && f.max_conns > 0 ? ' (单入口)' : ''}
            </span>
            {f.bandwidth_limit ? (
              <span>
                限速 <Mono>{f.bandwidth_limit}</Mono>
                {isMultiEntry ? ' (单入口)' : ''}
              </span>
            ) : null}
          </div>
          {isMultiEntry ? (
            <div className="flex flex-wrap items-center gap-1.5 pt-0.5 text-[11px]">
              {entryStatuses.map((es) => {
                const isErr = es.status === 'bind_error' || es.status === 'error';
                const dotClass =
                  es.status === 'running'
                    ? 'bg-emerald-500'
                    : isErr
                      ? 'bg-destructive'
                      : es.status === 'pending'
                        ? 'bg-amber-500'
                        : 'bg-muted-foreground/40';
                return (
                  <span
                    key={es.client_id}
                    title={es.message || `${es.client_name} · ${es.status}`}
                    className={cn(
                      'inline-flex flex-wrap items-center gap-1.5 rounded-md border px-2 py-0.5',
                      isErr
                        ? 'border-destructive/40 bg-destructive/5 text-destructive'
                        : 'border-border/70 bg-muted/30 text-muted-foreground',
                    )}
                  >
                    <span className={cn('size-1.5 rounded-full', dotClass)} />
                    <span className={cn('font-medium', isErr ? 'text-destructive' : 'text-foreground')}>
                      {es.client_name}
                    </span>
                    <Mono className="text-[10px]">
                      {formatBindEndpoint(es.bind_addr, f.listen_port)}
                    </Mono>
                    <span className="text-[10px]">({es.active_conns}连)</span>
                    {!es.client_online ? (
                      <span className="rounded bg-muted px-1 text-[10px] text-muted-foreground">
                        离线
                      </span>
                    ) : null}
                    {isErr && es.message ? (
                      <span className="max-w-52 truncate text-[10px]">{es.message}</span>
                    ) : null}
                  </span>
                );
              })}
            </div>
          ) : null}
          {f.runtime_message ? (
            <p className="text-xs text-destructive">{f.runtime_message}</p>
          ) : null}
        </div>

        <div className="flex shrink-0 flex-wrap items-center gap-1">
          <Switch
            size="sm"
            checked={f.enabled}
            aria-label={`${f.name} 启用`}
            onCheckedChange={(next) => toggleForwardMut.mutate({ id: f.id, next })}
          />
          <Button
            type="button"
            variant="ghost"
            size="sm"
            className="h-7 px-2 text-xs text-primary hover:text-primary"
            title="对该转发规则执行全链路分段连通性与延迟诊断"
            onClick={() => openForwardDiagnose(f)}
          >
            <Activity className="size-3" />
            诊断
          </Button>
          <Button
            type="button"
            variant="ghost"
            size="sm"
            className="h-7 px-2 text-xs"
            title={
              isMultiEntry
                ? '从全部入口端口池交集重新分配端口（将同步更换所有入口监听端口）'
                : '从入口端口池重新分配端口'
            }
            onClick={() => reallocForwardMut.mutate(f.id)}
          >
            <Shuffle className="size-3" />
            换口
          </Button>
          <Button
            type="button"
            variant="ghost"
            size="sm"
            className="h-7 px-2 text-xs"
            title="清零累计流量"
            onClick={() => resetTrafficMut.mutate(f.id)}
          >
            <RotateCcw className="size-3" />
            清零
          </Button>
          <Button
            type="button"
            variant="ghost"
            size="sm"
            className="h-7 px-2 text-xs"
            onClick={() => openEditForward(f)}
          >
            编辑
          </Button>
          <Button
            type="button"
            variant="ghost"
            size="icon-xs"
            aria-label={`删除转发规则 ${f.name}`}
            className="text-destructive hover:text-destructive"
            onClick={() => setDeleteForwardTarget(f)}
          >
            <Trash2 className="size-3.5" />
          </Button>
        </div>
      </div>
    );
  }

  // ---------- 渲染非入口节点（middle / exit）配置卡 ----------
  function renderRelayNodeCard(node: TunnelFormNode, badgeLabel: string, removable: boolean) {
    const selectedClient = clientById.get(node.client_id);
    const advOpen = Boolean(expandedNodes[node._key]);
    const localPortStr = node.listen_port && node.listen_port > 0 ? `:${node.listen_port}` : ':自动分配';
    const previewHost = node.extHost.trim().replace(/^\[+|\]+$/g, '');
    const previewHostFmt = previewHost.includes(':') ? `[${previewHost}]` : previewHost;
    const previewDialPort = node.extPort.trim() ? `:${node.extPort.trim()}` : localPortStr;

    return (
      <div
        key={node._key}
        className="space-y-3 rounded-xl border border-border/80 bg-card/70 p-3.5 shadow-2xs"
      >
        <div className="flex items-center justify-between gap-2">
          <div className="flex items-center gap-2">
            <Badge
              variant="outline"
              className={cn(
                'text-[11px] font-medium',
                node.role === 'middle'
                  ? 'border-amber-500/30 bg-amber-500/10 text-amber-600 dark:text-amber-400'
                  : 'border-emerald-500/30 bg-emerald-500/10 text-emerald-600 dark:text-emerald-400',
              )}
            >
              {badgeLabel}
            </Badge>
            {selectedClient ? (
              <span className="text-xs text-muted-foreground">
                节点地址: <Mono>{clientIpHint(selectedClient)}</Mono>
              </span>
            ) : null}
          </div>
          <div className="flex items-center gap-1">
            <Button
              type="button"
              variant="ghost"
              size="sm"
              className="h-7 gap-1 px-2 text-xs text-muted-foreground"
              onClick={() =>
                setExpandedNodes((prev) => ({ ...prev, [node._key]: !prev[node._key] }))
              }
            >
              <SlidersHorizontal className="size-3" />
              节点设置
            </Button>
            {removable ? (
              <Button
                type="button"
                variant="ghost"
                size="icon-xs"
                aria-label={`移除 ${badgeLabel}`}
                className="text-destructive hover:text-destructive"
                onClick={() => removeFormNode(node._key)}
              >
                <Trash2 className="size-3.5" />
              </Button>
            ) : null}
          </div>
        </div>

        <div className="grid gap-3 sm:grid-cols-[1fr_140px]">
          <div className="space-y-1.5">
            <Label className="text-xs">选择节点</Label>
            <Select
              value={node.client_id || undefined}
              onValueChange={(v) => updateFormNode(node._key, { client_id: v })}
            >
              <SelectTrigger className="w-full" aria-label={`${badgeLabel} 选择客户端`}>
                <SelectValue placeholder="选择客户端节点…" />
              </SelectTrigger>
              <SelectContent>
                {clients.map((c) => {
                  const taken = isClientTakenByOther(c.id, node._key);
                  return (
                    <SelectItem key={c.id} value={c.id} disabled={taken}>
                      {c.name}（{c.online ? '在线' : '离线'} · {clientIpHint(c)}
                      {taken ? ' · 已选' : ''}）
                    </SelectItem>
                  );
                })}
              </SelectContent>
            </Select>
          </div>
          <div className="space-y-1.5">
            <Label className="text-xs">本机监听端口</Label>
            <Input
              type="number"
              min={0}
              max={65535}
              value={node.listen_port && node.listen_port > 0 ? String(node.listen_port) : ''}
              onChange={(e) => {
                const raw = e.target.value.trim();
                const parsed = raw === '' ? 0 : Number(raw);
                updateFormNode(node._key, {
                  listen_port: Number.isNaN(parsed) ? 0 : Math.max(0, Math.min(65535, parsed)),
                });
              }}
              placeholder="留空自动分配"
            />
          </div>
        </div>

        {/* 接入方式分段切换：直连节点自身 IP vs 经外部端口映射 / 自定义地址接入 */}
        <div className="space-y-2 rounded-lg border border-border/70 bg-muted/25 p-2.5">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <span className="text-xs font-medium text-muted-foreground">上游如何连接该节点</span>
            <div className="inline-flex rounded-lg border border-border/80 bg-background/80 p-0.5 text-xs">
              <button
                type="button"
                onClick={() =>
                  updateFormNode(node._key, {
                    accessMode: 'direct',
                    extHost: '',
                    extPort: '',
                    connect_ip: '',
                  })
                }
                className={cn(
                  'rounded-md px-2.5 py-1 text-xs font-medium transition-colors',
                  node.accessMode === 'direct'
                    ? 'bg-primary text-primary-foreground shadow-2xs'
                    : 'text-muted-foreground hover:text-foreground',
                )}
              >
                直连节点自身 IP
              </button>
              <button
                type="button"
                onClick={() => updateFormNode(node._key, { accessMode: 'mapped' })}
                className={cn(
                  'rounded-md px-2.5 py-1 text-xs font-medium transition-colors',
                  node.accessMode === 'mapped'
                    ? 'bg-primary text-primary-foreground shadow-2xs'
                    : 'text-muted-foreground hover:text-foreground',
                )}
              >
                经端口映射 / 自定义地址接入
              </button>
            </div>
          </div>

          {node.accessMode === 'mapped' ? (
            <div className="space-y-2 pt-1">
              <div className="grid gap-2.5 sm:grid-cols-[1fr_140px]">
                <div className="space-y-1">
                  <Label className="text-xs">外部接入 IP / 域名</Label>
                  <Input
                    value={node.extHost}
                    onChange={(e) => updateFormNode(node._key, { extHost: e.target.value })}
                    placeholder="如 203.0.113.10 或 relay.example.com"
                  />
                </div>
                <div className="space-y-1">
                  <Label className="text-xs">外部接入端口</Label>
                  <Input
                    type="number"
                    min={1}
                    max={65535}
                    value={node.extPort}
                    onChange={(e) => updateFormNode(node._key, { extPort: e.target.value })}
                    placeholder="同本机可留空"
                  />
                </div>
              </div>
              <div className="flex items-start gap-1.5 rounded-md border border-primary/20 bg-primary/5 px-2.5 py-1.5 text-xs text-foreground">
                <Globe className="mt-0.5 size-3.5 shrink-0 text-primary" />
                <span>
                  实时核对：上游将连接{' '}
                  <Mono className="font-semibold text-primary">
                    {previewHostFmt || '待填写外部地址'}
                    {previewDialPort}
                  </Mono>
                  ，请确保外部转发/NAT 已将该端口映射至本机{' '}
                  <Mono className="font-semibold">{localPortStr}</Mono>。
                </span>
              </div>
            </div>
          ) : (
            <p className="text-xs text-muted-foreground">
              上游将直连该节点自身 IP（<Mono>{clientIpHint(selectedClient)}</Mono>）的{' '}
              <Mono>{localPortStr}</Mono> 端口。
            </p>
          )}
        </div>

        {/* 单节点折叠设置：节点协议覆盖 + 优先级 */}
        {advOpen ? (
          <div className="grid gap-3 border-t border-border/60 pt-3 sm:grid-cols-2">
            <div className="space-y-1">
              <Label className="text-xs">节点协议覆盖</Label>
              <Select
                value={node.protocol || INHERIT_PROTO}
                onValueChange={(v) =>
                  updateFormNode(node._key, { protocol: v === INHERIT_PROTO ? '' : v })
                }
              >
                <SelectTrigger className="w-full" aria-label={`${badgeLabel} 节点协议覆盖`}>
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value={INHERIT_PROTO}>跟随隧道默认协议</SelectItem>
                  {PROTOCOL_OPTIONS.map((p) => (
                    <SelectItem key={p.value} value={p.value}>
                      {p.label}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>
            <div className="space-y-1">
              <Label className="text-xs">优先级（数值越小越优先）</Label>
              <Input
                type="number"
                min={1}
                max={9999}
                value={String(node.priority ?? 100)}
                onChange={(e) => {
                  const n = Number(e.target.value);
                  updateFormNode(node._key, { priority: Number.isNaN(n) ? 100 : n });
                }}
              />
            </div>
          </div>
        ) : null}
      </div>
    );
  }

  // ---------- 渲染隧道卡片流向条 ----------
  function renderTunnelFlowBar(t: DirectTunnelRow) {
    const sorted = [...t.nodes].sort((a, b) => a.hop_index - b.hop_index || a.priority - b.priority);
    const groups = new Map<number, DirectTunnelNodeView[]>();
    for (const n of sorted) {
      const list = groups.get(n.hop_index) ?? [];
      list.push(n);
      groups.set(n.hop_index, list);
    }
    const tiers = Array.from(groups.entries()).sort((a, b) => a[0] - b[0]);

    return (
      <div className="flex flex-wrap items-center gap-2 rounded-xl border border-border/70 bg-muted/30 px-3 py-2 text-xs">
        {tiers.map(([hop, list], idx) => (
          <div key={hop} className="flex flex-wrap items-center gap-2">
            {idx > 0 ? (
              <div className="flex items-center gap-1 text-primary">
                <span className="rh-mono rounded bg-primary/10 px-1.5 py-0.5 text-[10px] font-semibold uppercase">
                  {t.protocol}
                </span>
                <ArrowRight className="size-3.5" />
              </div>
            ) : null}
            <div
              className={cn(
                'flex flex-wrap items-center gap-1.5',
                hop === 0 && list.length > 1
                  ? 'rounded-lg border border-primary/25 bg-primary/5 px-2 py-1'
                  : '',
              )}
            >
              {hop === 0 && list.length > 1 ? (
                <span className="text-[10px] font-semibold text-primary">
                  入口 ×{list.length}
                </span>
              ) : null}
              {list.map((n) => {
                const ep = formatNodeEndpointLabel(n);
                const roleTag = n.role === 'entry' ? '入口' : n.role === 'middle' ? '中转' : '出口';
                const nodeErr = n.runtime_status === 'bind_error' || n.runtime_status === 'error';
                return (
                  <span
                    key={n.id}
                    title={n.runtime_message || undefined}
                    className={cn(
                      'inline-flex flex-wrap items-center gap-1.5 rounded-lg border bg-background px-2 py-1',
                      nodeErr ? 'border-destructive/50' : 'border-border/80',
                    )}
                  >
                    <span
                      className={cn(
                        'size-1.5 rounded-full',
                        nodeErr
                          ? 'bg-destructive'
                          : n.client_online
                            ? 'bg-emerald-500'
                            : 'bg-muted-foreground/40',
                      )}
                    />
                    <span className="text-[10px] font-medium text-muted-foreground">{roleTag}</span>
                    {n.role !== 'entry' && ep.mapped ? (
                      <>
                        <Mono className="font-semibold text-primary">{ep.dialText}</Mono>
                        <ArrowRight className="size-3 text-muted-foreground" />
                        <span className="font-medium text-foreground">{n.client_name}</span>
                        <Mono className="text-muted-foreground">{ep.localPortText}</Mono>
                      </>
                    ) : (
                      <>
                        <span className="font-medium text-foreground">{n.client_name}</span>
                        {n.role !== 'entry' ? (
                          <Mono className="text-muted-foreground">{ep.localPortText}</Mono>
                        ) : null}
                      </>
                    )}
                    {nodeErr ? (
                      <Badge variant="destructive" className="px-1 py-0 text-[10px]">
                        {n.runtime_status}
                      </Badge>
                    ) : !n.client_online ? (
                      <Badge
                        variant="outline"
                        className="px-1 py-0 text-[10px] text-muted-foreground"
                      >
                        离线
                      </Badge>
                    ) : !n.supports_direct_tunnel ? (
                      <Badge variant="destructive" className="px-1 py-0 text-[10px]">
                        版本过旧
                      </Badge>
                    ) : null}
                  </span>
                );
              })}
            </div>
          </div>
        ))}
      </div>
    );
  }

  return (
    <div className="space-y-4">
      <TunnelHubLensBar />
      <PageHeader
        title="直连隧道"
        description="客户端之间直连加密中转（不经服务端数据面），在同一工作台内管理隧道链路与端口转发规则。"
        actions={
          <div className="flex flex-wrap items-center gap-2">
            {/* 页内双视图分段切换 */}
            <div className="inline-flex rounded-lg border border-border/80 bg-muted/40 p-0.5 text-xs">
              <button
                type="button"
                onClick={() => setActiveTab('tunnels')}
                className={cn(
                  'rounded-md px-2.5 py-1 text-xs font-medium transition-colors',
                  activeTab === 'tunnels'
                    ? 'bg-background text-foreground shadow-2xs'
                    : 'text-muted-foreground hover:text-foreground',
                )}
              >
                按隧道管理 ({tunnels.length})
              </button>
              <button
                type="button"
                onClick={() => setActiveTab('forwards')}
                className={cn(
                  'rounded-md px-2.5 py-1 text-xs font-medium transition-colors',
                  activeTab === 'forwards'
                    ? 'bg-background text-foreground shadow-2xs'
                    : 'text-muted-foreground hover:text-foreground',
                )}
              >
                全部转发端口 ({allForwards.length})
              </button>
            </div>
            <Button
              type="button"
              variant="outline"
              size="sm"
              onClick={() => {
                void tunnelsQ.refetch();
                void forwardsQ.refetch();
              }}
            >
              <RefreshCw className="size-3.5" />
              刷新
            </Button>
            {activeTab === 'tunnels' ? (
              <Button type="button" size="sm" onClick={openCreateTunnel}>
                <Plus className="size-3.5" />
                新建直连隧道
              </Button>
            ) : (
              <Button
                type="button"
                size="sm"
                onClick={() => openCreateForward()}
                disabled={tunnels.length === 0}
              >
                <Plus className="size-3.5" />
                添加转发端口
              </Button>
            )}
          </div>
        }
      />

      {activeTab === 'tunnels' ? (
        tunnels.length === 0 ? (
          <EmptyState
            icon={<Waypoints className="size-6" />}
            title="暂无直连隧道"
            description="选择入口节点与出口节点即可建立端到端加密直连链路，支持外部异端口映射与多载体池并发。"
            action={
              <Button type="button" size="sm" onClick={openCreateTunnel}>
                <Plus className="size-3.5" />
                新建直连隧道
              </Button>
            }
          />
        ) : (
          <div className="space-y-4">
            {tunnels.map((t) => {
              const tForwards = forwardsByTunnel.get(t.id) ?? [];
              return (
                <Card key={t.id} className="border-border/80">
                  <CardHeader className="flex flex-col gap-3 pb-3 sm:flex-row sm:items-center sm:justify-between">
                    <div className="min-w-0 space-y-1">
                      <div className="flex flex-wrap items-center gap-2">
                        <span className="text-base font-semibold text-foreground">{t.name}</span>
                        <Badge variant="secondary" className="rh-mono text-[11px] uppercase">
                          {t.protocol}
                        </Badge>
                        <StatusBadge
                          signal={tunnelStatusSignal(t.runtime_status)}
                          text={t.runtime_status}
                        />
                        {t.bandwidth_limit ? (
                          <Badge variant="outline" className="rh-mono text-[11px]">
                            限速 {t.bandwidth_limit}
                          </Badge>
                        ) : null}
                        {t.use_compression ? (
                          <Badge variant="outline" className="text-[11px]">
                            压缩
                          </Badge>
                        ) : null}
                      </div>
                      {t.remark ? (
                        <p className="text-xs text-muted-foreground">{t.remark}</p>
                      ) : null}
                      {t.runtime_message ? (
                        <p className="text-xs text-destructive">{t.runtime_message}</p>
                      ) : null}
                    </div>

                    <div className="flex shrink-0 flex-wrap items-center gap-1.5">
                      <Switch
                        checked={t.enabled}
                        aria-label={`${t.name} 启用`}
                        onCheckedChange={(next) => toggleTunnelMut.mutate({ id: t.id, next })}
                      />
                      <Button
                        type="button"
                        size="sm"
                        variant="secondary"
                        onClick={() => openCreateForward(t.id)}
                      >
                        <Plus className="size-3.5" />
                        添加转发端口
                      </Button>
                      <Button
                        type="button"
                        variant="ghost"
                        size="sm"
                        onClick={() => setRotateTarget(t)}
                      >
                        <KeyRound className="size-3.5" />
                        轮换密钥
                      </Button>
                      <Button type="button" variant="ghost" size="sm" onClick={() => openEditTunnel(t)}>
                        编辑
                      </Button>
                      <Button
                        type="button"
                        variant="ghost"
                        size="icon-sm"
                        aria-label={`删除隧道 ${t.name}`}
                        className="text-destructive hover:text-destructive"
                        onClick={() => setDeleteTunnelTarget(t)}
                      >
                        <Trash2 className="size-3.5" />
                      </Button>
                    </div>
                  </CardHeader>

                  <CardContent className="space-y-3 pt-0">
                    {renderTunnelFlowBar(t)}

                    {/* 隧道卡片内嵌转发端口列表 */}
                    <div className="space-y-2 rounded-xl border border-border/60 bg-muted/15 p-3">
                      <div className="flex items-center justify-between gap-2">
                        <span className="flex items-center gap-1.5 text-xs font-medium text-muted-foreground">
                          <Route className="size-3.5" />
                          转发端口（{tForwards.length}）
                        </span>
                        <Button
                          type="button"
                          variant="ghost"
                          size="sm"
                          className="h-6 px-2 text-xs text-primary"
                          onClick={() => openCreateForward(t.id)}
                        >
                          <Plus className="size-3" />
                          添加
                        </Button>
                      </div>
                      {tForwards.length === 0 ? (
                        <div className="flex items-center justify-between rounded-lg border border-dashed border-border/70 px-3 py-2 text-xs text-muted-foreground">
                          <span>尚未配置端口转发规则，添加后入口节点即开始监听并经此隧道转发流量。</span>
                          <Button
                            type="button"
                            variant="outline"
                            size="sm"
                            className="h-7 shrink-0 text-xs"
                            onClick={() => openCreateForward(t.id)}
                          >
                            + 添加转发端口
                          </Button>
                        </div>
                      ) : (
                        <div className="space-y-2">
                          {tForwards.map((f) => renderForwardRow(f, false))}
                        </div>
                      )}
                    </div>
                  </CardContent>
                </Card>
              );
            })}
          </div>
        )
      ) : (
        <div className="space-y-3">
          <div className="flex flex-wrap items-center justify-between gap-2">
            <Select
              value={filterTunnelId ? String(filterTunnelId) : ALL_TUNNELS}
              onValueChange={(v) => {
                if (v && v !== ALL_TUNNELS) setSearchParams({ tunnel: v });
                else setSearchParams({});
              }}
            >
              <SelectTrigger aria-label="按直连隧道筛选" className="h-8 w-52 text-xs">
                <SelectValue placeholder="全部直连隧道" />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value={ALL_TUNNELS}>全部直连隧道</SelectItem>
                {tunnels.map((t) => (
                  <SelectItem key={t.id} value={String(t.id)}>
                    {t.name}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
            <span className="text-xs text-muted-foreground">
              共 {filteredForwards.length} 条转发规则
            </span>
          </div>

          {filteredForwards.length === 0 ? (
            <EmptyState
              icon={<Route className="size-6" />}
              title="暂无直连转发端口"
              description={
                tunnels.length === 0
                  ? '请先切回「按隧道管理」创建至少一条直连隧道。'
                  : '监听端口留空即可自动从入口节点端口池分配可用端口。'
              }
              action={
                tunnels.length > 0 ? (
                  <Button type="button" size="sm" onClick={() => openCreateForward()}>
                    <Plus className="size-3.5" />
                    添加转发端口
                  </Button>
                ) : undefined
              }
            />
          ) : (
            <div className="space-y-2.5">
              {filteredForwards.map((f) => renderForwardRow(f, true))}
            </div>
          )}
        </div>
      )}

      {/* ---------- 步骤化直连隧道创建 / 编辑抽屉 ---------- */}
      <Sheet
        open={tunnelSheetOpen}
        onOpenChange={(o) => !saveTunnelMut.isPending && setTunnelSheetOpen(o)}
      >
        <SheetContent side="right" className="flex w-full flex-col gap-0 p-0 sm:max-w-2xl">
          <SheetHeader className="border-b border-border/80 bg-muted/30 px-6 py-4 pr-11">
            <div className="flex items-center gap-2 text-xs font-medium text-primary">
              <Waypoints className="size-3.5" />
              <span>DIRECT TUNNEL</span>
            </div>
            <SheetTitle className="text-base sm:text-lg">
              {editingTunnel ? `编辑直连隧道: ${editingTunnel.name}` : '新建直连隧道'}
            </SheetTitle>
            <SheetDescription className="text-xs sm:text-sm">
              按「入口 → 可选中转 → 出口」步骤配置节点链路；支持外部异端口映射与端口自动分配。
            </SheetDescription>

            {/* 顶部实时拓扑预览条 */}
            <div className="mt-2 flex flex-wrap items-center gap-1.5 rounded-xl border border-primary/20 bg-background/90 px-3 py-2 text-xs">
              <span className="inline-flex items-center gap-1 rounded-md bg-primary/10 px-2 py-0.5 font-medium text-primary">
                <Server className="size-3" />
                {clientById.get(entryNodes[0]?.client_id ?? '')?.name ?? '待选入口'}
                {entryNodes.length > 1 ? ` +${entryNodes.length - 1}入口` : ''}
              </span>
              {middleNodes.map((m) => {
                const cName = clientById.get(m.client_id)?.name ?? '待选中转';
                const tag = middleDisplayInfo.info.get(m._key)?.label ?? '中转';
                const mapped = m.accessMode === 'mapped' && m.extHost.trim();
                return (
                  <span key={m._key} className="inline-flex items-center gap-1.5">
                    <ArrowRight className="size-3 text-muted-foreground" />
                    <span className="inline-flex items-center gap-1 rounded-md bg-amber-500/10 px-2 py-0.5 font-medium text-amber-600 dark:text-amber-400">
                      {tag}: {cName}
                      {mapped ? ` (映射)` : ''}
                    </span>
                  </span>
                );
              })}
              <ArrowRight className="size-3 text-muted-foreground" />
              <span className="inline-flex items-center gap-1 rounded-md bg-emerald-500/10 px-2 py-0.5 font-medium text-emerald-600 dark:text-emerald-400">
                {clientById.get(exitNodes[0]?.client_id ?? '')?.name ?? '待选出口'}
                {exitNodes.length > 1 ? ` +${exitNodes.length - 1}备` : ''}
              </span>
              <span className="ml-auto rh-mono rounded bg-muted px-1.5 py-0.5 text-[10px] uppercase text-muted-foreground">
                {protocol}
              </span>
            </div>
          </SheetHeader>

          <div className="flex-1 space-y-4 overflow-y-auto px-6 py-5">
            {/* 基本信息 */}
            <section className="grid gap-4 rounded-xl border border-border/80 bg-card/60 p-4 sm:grid-cols-2">
              <div className="space-y-1.5">
                <Label htmlFor="dt-name">隧道名称</Label>
                <Input
                  id="dt-name"
                  value={name}
                  onChange={(e) => setName(e.target.value)}
                  placeholder="例如 edge-to-core"
                />
              </div>
              <div className="space-y-1.5">
                <Label>加密载体协议</Label>
                <Select value={protocol} onValueChange={setProtocol}>
                  <SelectTrigger className="w-full" aria-label="加密载体协议">
                    <SelectValue />
                  </SelectTrigger>
                  <SelectContent>
                    {PROTOCOL_OPTIONS.map((p) => (
                      <SelectItem key={p.value} value={p.value}>
                        {p.label}
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              </div>
            </section>

            {/* 步骤 1 · 入口节点 */}
            <section className="space-y-3 rounded-xl border border-border/80 bg-card/60 p-4">
              <div className="flex items-center justify-between gap-2">
                <div className="flex items-center gap-2">
                  <span className="flex size-5 items-center justify-center rounded-full bg-primary text-[11px] font-bold text-primary-foreground">
                    1
                  </span>
                  <h3 className="text-sm font-semibold text-foreground">
                    入口节点（接收业务流量{entryNodes.length > 1 ? ` · 共 ${entryNodes.length} 个` : ''}）
                  </h3>
                </div>
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  className="h-7 text-xs"
                  onClick={addEntryNode}
                >
                  <Plus className="size-3" />
                  添加入口节点
                </Button>
              </div>
              <div className="space-y-2.5">
                {entryNodes.map((en, idx) => {
                  const selectedClient = clientById.get(en.client_id);
                  const entryLabel = entryNodes.length > 1 ? `入口 ${idx + 1}` : '入口节点';
                  return (
                    <div
                      key={en._key}
                      className="space-y-2.5 rounded-xl border border-border/75 bg-background/70 p-3"
                    >
                      <div className="flex items-center justify-between gap-2">
                        <div className="flex flex-wrap items-center gap-2 text-xs">
                          <Badge
                            variant="outline"
                            className="border-primary/30 bg-primary/10 text-[11px] font-medium text-primary"
                          >
                            {entryLabel}
                          </Badge>
                          {selectedClient ? (
                            <span className="text-muted-foreground">
                              地址 <Mono>{clientIpHint(selectedClient)}</Mono> · 端口池{' '}
                              <Mono>{selectedClient.port_range || '默认(10000-60000)'}</Mono>
                            </span>
                          ) : null}
                        </div>
                        {entryNodes.length > 1 ? (
                          <Button
                            type="button"
                            variant="ghost"
                            size="icon-xs"
                            aria-label={`移除 ${entryLabel}`}
                            className="text-destructive hover:text-destructive"
                            onClick={() => removeFormNode(en._key)}
                          >
                            <Trash2 className="size-3.5" />
                          </Button>
                        ) : null}
                      </div>
                      <div
                        className={cn(
                          'grid gap-3',
                          showEntryStrategy ? 'sm:grid-cols-[1fr_160px]' : '',
                        )}
                      >
                        <div className="space-y-1.5">
                          <Label className="text-xs">选择入口节点</Label>
                          <Select
                            value={en.client_id || undefined}
                            onValueChange={(v) => updateFormNode(en._key, { client_id: v })}
                          >
                            <SelectTrigger className="w-full" aria-label={`选择${entryLabel}`}>
                              <SelectValue placeholder="选择客户端节点…" />
                            </SelectTrigger>
                            <SelectContent>
                              {clients.map((c) => {
                                const taken = isClientTakenByOther(c.id, en._key);
                                return (
                                  <SelectItem key={c.id} value={c.id} disabled={taken}>
                                    {c.name}（{c.online ? '在线' : '离线'}
                                    {taken ? ' · 已选' : ''}）
                                  </SelectItem>
                                );
                              })}
                            </SelectContent>
                          </Select>
                        </div>
                        {showEntryStrategy ? (
                          <div className="space-y-1.5">
                            <Label className="text-xs">多节点选路策略</Label>
                            <Select
                              value={en.strategy || 'fifo'}
                              onValueChange={(v) => updateFormNode(en._key, { strategy: v })}
                            >
                              <SelectTrigger className="w-full" aria-label={`${entryLabel}选路策略`}>
                                <SelectValue />
                              </SelectTrigger>
                              <SelectContent>
                                {STRATEGY_OPTIONS.map((s) => (
                                  <SelectItem key={s.value} value={s.value}>
                                    {s.label}
                                  </SelectItem>
                                ))}
                              </SelectContent>
                            </Select>
                          </div>
                        ) : null}
                      </div>
                    </div>
                  );
                })}
              </div>
              {entryPortCheck ? (
                entryPortCheck.intersection.hasIntersection ? (
                  <p className="text-xs text-muted-foreground">
                    多入口自动分配交集端口范围：<Mono>{entryPortCheck.intersection.formatted}</Mono>
                    （下属转发规则将同时下发至全部入口）。
                  </p>
                ) : (
                  <div className="flex items-start gap-2 rounded-lg border border-amber-500/40 bg-amber-500/10 px-3 py-2 text-xs text-amber-700 dark:text-amber-300">
                    <AlertTriangle className="mt-0.5 size-3.5 shrink-0" />
                    <span>
                      {entryPortCheck.intersection.invalidIndex !== undefined
                        ? `入口节点 ${entryPortCheck.invalidClientName || `#${entryPortCheck.intersection.invalidIndex + 1}`} 的端口范围格式非法，请检查客户端端口池配置。`
                        : '当前多入口节点的自动端口范围无交集（仅影响自动分配端口，仍可手工指定各入口均允许的端口，或调整节点端口池）。'}
                    </span>
                  </div>
                )
              ) : null}
            </section>

            {/* 可选中转跳插入区 */}
            <section className="space-y-3">
              <div className="flex items-center justify-between gap-2 px-1">
                <span className="text-xs font-medium text-muted-foreground">
                  可选中转跳（当前 {middleDisplayInfo.tierCount} / {MAX_MIDDLE_HOPS} 层）
                </span>
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  className="h-7 text-xs"
                  disabled={middleDisplayInfo.tierCount >= MAX_MIDDLE_HOPS}
                  onClick={insertMiddleNode}
                >
                  <Plus className="size-3" />
                  插入中转节点
                </Button>
              </div>
              {middleNodes.length > 0 ? (
                <div className="space-y-3">
                  {middleNodes.map((m) =>
                    renderRelayNodeCard(
                      m,
                      middleDisplayInfo.info.get(m._key)?.label ?? '中转',
                      true,
                    ),
                  )}
                </div>
              ) : null}
            </section>

            {/* 步骤 2 · 出口节点 */}
            <section className="space-y-3 rounded-xl border border-border/80 bg-card/60 p-4">
              <div className="flex items-center justify-between gap-2">
                <div className="flex items-center gap-2">
                  <span className="flex size-5 items-center justify-center rounded-full bg-emerald-600 text-[11px] font-bold text-white">
                    2
                  </span>
                  <h3 className="text-sm font-semibold text-foreground">
                    出口节点（转发至目标地址）
                  </h3>
                </div>
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  className="h-7 text-xs"
                  onClick={addBackupExit}
                >
                  <Plus className="size-3" />
                  添加备用出口
                </Button>
              </div>
              <div className="space-y-3">
                {exitNodes.map((ex, idx) =>
                  renderRelayNodeCard(
                    ex,
                    idx === 0 ? '主出口' : `备用出口 ${idx}`,
                    exitNodes.length > 1,
                  ),
                )}
              </div>
            </section>

            {/* 底部折叠：隧道高级配置 */}
            <Collapsible
              open={advancedOpen}
              onOpenChange={setAdvancedOpen}
              className="rounded-xl border border-border/80 bg-muted/20"
            >
              <div className="flex items-center justify-between gap-2 px-4 py-2.5">
                <CollapsibleTrigger asChild>
                  <Button
                    type="button"
                    variant="ghost"
                    size="sm"
                    className="h-auto gap-1.5 px-1 py-1 text-sm font-medium"
                  >
                    <span>隧道高级配置（限速 / 压缩 / 私网目标 / 拨号偏好 / 备注）</span>
                    <ChevronDown
                      className={cn('size-4 transition-transform', advancedOpen && 'rotate-180')}
                    />
                  </Button>
                </CollapsibleTrigger>
                <span className="text-xs text-muted-foreground">
                  {advancedOpen ? '已展开' : '按需配置'}
                </span>
              </div>
              <CollapsibleContent className="grid gap-4 border-t border-border/70 p-4 sm:grid-cols-2">
                <div className="space-y-1.5">
                  <Label>拨号地址偏好</Label>
                  <Select value={ipPref} onValueChange={setIpPref}>
                    <SelectTrigger className="w-full" aria-label="拨号地址偏好">
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                      <SelectItem value="auto">自动（优先 IPv4）</SelectItem>
                      <SelectItem value="v4">优先 IPv4</SelectItem>
                      <SelectItem value="v6">优先 IPv6</SelectItem>
                    </SelectContent>
                  </Select>
                </div>
                <div className="space-y-1.5">
                  <Label htmlFor="dt-bw">隧道级带宽限速</Label>
                  <Input
                    id="dt-bw"
                    value={bandwidthLimit}
                    onChange={(e) => setBandwidthLimit(e.target.value)}
                    placeholder="留空不限，如 50MB"
                  />
                </div>
                <div className="flex items-center justify-between gap-3 rounded-lg border border-border/70 bg-background/70 p-3">
                  <div>
                    <div className="text-xs font-medium text-foreground">启用隧道压缩</div>
                    <p className="text-[11px] text-muted-foreground">
                      适合文本/未压缩协议，高速加密流量建议保持关闭。
                    </p>
                  </div>
                  <Switch
                    checked={useCompression}
                    aria-label="启用隧道压缩"
                    onCheckedChange={setUseCompression}
                  />
                </div>
                <div className="flex items-center justify-between gap-3 rounded-lg border border-border/70 bg-background/70 p-3">
                  <div>
                    <div className="text-xs font-medium text-foreground">允许访问私网目标</div>
                    <p className="text-[11px] text-muted-foreground">
                      须同时在出口节点开启私网出站权限才生效。
                    </p>
                  </div>
                  <Switch
                    checked={allowPrivateTargets}
                    aria-label="允许访问私网目标"
                    onCheckedChange={setAllowPrivateTargets}
                  />
                </div>
                <div className="space-y-1.5 sm:col-span-2">
                  <Label htmlFor="dt-remark">备注</Label>
                  <Input
                    id="dt-remark"
                    value={remark}
                    onChange={(e) => setRemark(e.target.value)}
                    placeholder="可选说明"
                  />
                </div>
              </CollapsibleContent>
            </Collapsible>
          </div>

          <SheetFooter className="flex-row items-center justify-end gap-2 border-t border-border/80 bg-card/90 px-6 py-4">
            <Button type="button" variant="outline" onClick={() => setTunnelSheetOpen(false)}>
              取消
            </Button>
            <Button type="button" disabled={saveTunnelMut.isPending} onClick={submitTunnelForm}>
              {saveTunnelMut.isPending ? <Loader2 className="size-4 animate-spin" /> : null}
              {editingTunnel ? '保存变更' : '创建直连隧道'}
            </Button>
          </SheetFooter>
        </SheetContent>
      </Sheet>

      {/* ---------- 共用转发规则抽屉 ---------- */}
      <DirectForwardSheet
        open={forwardSheetOpen}
        onOpenChange={setForwardSheetOpen}
        tunnels={tunnels}
        clients={clients}
        editing={editingForward}
        defaultTunnelId={forwardDefaultTunnelId}
      />

      {/* ---------- 转发规则全链路诊断弹窗 ---------- */}
      <Dialog open={diagForward !== null} onOpenChange={(o) => !o && setDiagForward(null)}>
        <DialogContent className="sm:max-w-xl">
          <DialogHeader>
            <DialogTitle>转发规则全链路诊断 · {diagForward?.name}</DialogTitle>
            <DialogDescription>
              自动按该规则绑定的直连隧道与目标地址执行分段探测：中继段测量真实单跳 1-RTT（PEER_PING/PONG）及全握手耗时，出口段测量至业务目标 TCP 1-RTT。
            </DialogDescription>
          </DialogHeader>
          {(() => {
            const diagTunnel = diagForward
              ? tunnels.find((t) => t.id === diagForward.tunnel_id)
              : undefined;
            const nodeById = new Map((diagTunnel?.nodes ?? []).map((nd) => [nd.id, nd]));
            const entrySummaries = diagResult ? summarizeDiagnoseByEntry(diagResult) : [];
            const roleLabel = (role: string) =>
              role === 'entry' ? '入口' : role === 'middle' ? '中转' : '出口';

            return (
              <div className="space-y-3">
                {diagForward ? (
                  <div className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-border/80 bg-muted/30 px-3 py-2 text-xs">
                    <div className="flex min-w-0 flex-wrap items-center gap-1.5">
                      <Mono className="font-semibold text-foreground">
                        {formatBindEndpoint(diagForward.listen_ip || '默认', diagForward.listen_port)}
                      </Mono>
                      <ArrowRight className="size-3 text-muted-foreground" />
                      <Badge variant="outline" className="text-[11px]">
                        {diagTunnel?.name ?? diagForward.tunnel_name ?? `#${diagForward.tunnel_id}`}
                      </Badge>
                      <ArrowRight className="size-3 text-muted-foreground" />
                      <Mono className="truncate text-foreground">
                        {diagForward.remote_addrs.join(', ')}
                      </Mono>
                    </div>
                    <Button
                      type="button"
                      size="sm"
                      variant="outline"
                      className="h-7 shrink-0 text-xs"
                      disabled={diagMut.isPending}
                      onClick={() => diagMut.mutate(diagForward.id)}
                    >
                      {diagMut.isPending ? (
                        <Loader2 className="size-3.5 animate-spin" />
                      ) : (
                        <RefreshCw className="size-3" />
                      )}
                      重新诊断
                    </Button>
                  </div>
                ) : null}

                {diagResult ? (
                  <div className="space-y-2 rounded-lg border border-border/80 bg-muted/20 p-3 text-xs">
                    {entrySummaries.length > 0 ? (
                      <div className="space-y-1.5">
                        {entrySummaries.map((es) => (
                          <div
                            key={es.clientId}
                            className={cn(
                              'flex items-center justify-between rounded-md border px-2.5 py-1.5',
                              es.ok
                                ? 'border-emerald-500/25 bg-emerald-500/10 text-emerald-700 dark:text-emerald-300'
                                : 'border-destructive/30 bg-destructive/10 text-destructive',
                            )}
                          >
                            <span className="font-medium">
                              {entrySummaries.length > 1
                                ? `入口 ${es.clientName} → 目标（常驻池）`
                                : '预计端到端业务往返延迟（常驻池）'}
                            </span>
                            <Mono className="font-semibold">
                              {es.ok && es.totalRttMs !== null ? `≈ ${es.totalRttMs}ms` : '链路异常'}
                            </Mono>
                          </div>
                        ))}
                      </div>
                    ) : null}

                    {diagResult.nodes.map((n, idx) => (
                      <div
                        key={`${n.client_id}-${idx}`}
                        className="space-y-1.5 border-b border-border/50 pb-2 last:border-b-0 last:pb-0"
                      >
                        <div className="flex items-center justify-between gap-2">
                          <span className="font-medium text-foreground">
                            {roleLabel(n.role)} · {n.client_name}
                          </span>
                          <StatusBadge
                            signal={
                              n.status === 'ok'
                                ? 'ok'
                                : n.status === 'timeout'
                                  ? 'warn'
                                  : 'error'
                            }
                            text={n.status}
                          />
                        </div>
                        {n.results?.map((h, hi) => {
                          const nextNode = n.role !== 'exit' ? nodeById.get(h.node_id) : undefined;
                          const segLabel =
                            n.role === 'exit'
                              ? `${n.client_name} → 目标`
                              : nextNode
                                ? `${n.client_name} → ${nextNode.client_name}`
                                : `${n.client_name} → 下一跳`;
                          return (
                            <div
                              key={hi}
                              className="flex flex-wrap items-center justify-between gap-2 rounded-md bg-background/80 px-2.5 py-1.5 text-muted-foreground"
                            >
                              <div className="flex min-w-0 flex-wrap items-center gap-1.5">
                                <span className="font-medium text-foreground">{segLabel}</span>
                                <Mono className="text-[11px]">{h.addr}</Mono>
                              </div>
                              <div className="flex shrink-0 items-center gap-2">
                                {h.ok ? (
                                  <>
                                    <Mono className="font-semibold text-emerald-600 dark:text-emerald-400">
                                      {h.rtt_ms ?? 0}ms
                                    </Mono>
                                    {typeof h.handshake_ms === 'number' ? (
                                      <span className="text-[11px] text-muted-foreground">
                                        (全握手 {h.handshake_ms}ms)
                                      </span>
                                    ) : null}
                                  </>
                                ) : (
                                  <span className="text-destructive">
                                    FAIL · {h.error ?? 'unreachable'}
                                  </span>
                                )}
                              </div>
                            </div>
                          );
                        })}
                        {n.message && (!n.results || n.results.length === 0) ? (
                          <p className="pl-2 text-muted-foreground">{n.message}</p>
                        ) : null}
                      </div>
                    ))}
                  </div>
                ) : diagMut.isPending ? (
                  <div className="flex items-center justify-center gap-2 py-6 text-xs text-muted-foreground">
                    <Loader2 className="size-4 animate-spin" />
                    正在执行全链路分段诊断…
                  </div>
                ) : null}
              </div>
            );
          })()}
          <DialogFooter>
            <Button type="button" variant="outline" onClick={() => setDiagForward(null)}>
              关闭
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <ConfirmDialog
        destructive
        open={rotateTarget !== null}
        onOpenChange={(o) => !o && setRotateTarget(null)}
        title={`轮换隧道 ${rotateTarget?.name ?? ''} 的中继密钥?`}
        description="采用双密钥零中断过渡窗口，存量连接不受影响，60 秒后自动清理旧密钥。"
        confirmText="确认轮换"
        onConfirm={async () => {
          if (rotateTarget) await rotateMut.mutateAsync(rotateTarget.id);
        }}
      />

      <ConfirmDialog
        destructive
        open={deleteTunnelTarget !== null}
        onOpenChange={(o) => !o && setDeleteTunnelTarget(null)}
        title={`删除直连隧道 ${deleteTunnelTarget?.name ?? ''}?`}
        description="将同时删除该隧道名下的全部转发端口规则，节点会立即停止对应监听。"
        confirmText="确认删除"
        onConfirm={async () => {
          if (deleteTunnelTarget) await deleteTunnelMut.mutateAsync(deleteTunnelTarget.id);
        }}
      />

      <ConfirmDialog
        destructive
        open={deleteForwardTarget !== null}
        onOpenChange={(o) => !o && setDeleteForwardTarget(null)}
        title={`删除转发端口 ${deleteForwardTarget?.name ?? ''}?`}
        description="删除后入口节点将立即停止监听该端口。"
        confirmText="确认删除"
        onConfirm={async () => {
          if (deleteForwardTarget) await deleteForwardMut.mutateAsync(deleteForwardTarget.id);
        }}
      />
    </div>
  );
}
