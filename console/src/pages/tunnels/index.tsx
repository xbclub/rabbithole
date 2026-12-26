import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import {
  Activity,
  KeyRound,
  Loader2,
  Plus,
  RefreshCw,
  Route,
  Trash2,
  Waypoints,
} from 'lucide-react';
import { useMemo, useState } from 'react';
import { Link } from 'react-router';

import {
  createDirectTunnel,
  deleteDirectTunnel,
  diagnoseDirectTunnel,
  disableDirectTunnel,
  enableDirectTunnel,
  listClients,
  listDirectTunnels,
  rotateDirectTunnelSecrets,
  updateDirectTunnel,
} from '@/api/rabbithole';
import type {
  DirectTunnelNodeInput,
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
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet';
import { Switch } from '@/components/ui/switch';
import { Textarea } from '@/components/ui/textarea';
import { tunnelStatusSignal } from '@/features/direct-tunnel/helpers';
import { feedbackError, feedbackSuccess } from '@/lib/feedback';
import { qk } from '@/lib/query-keys';
import { ROUTES } from '@/router/paths';

const DEFAULT_NODE = (role: 'entry' | 'middle' | 'exit', hopIndex: number): DirectTunnelNodeInput => ({
  client_id: '',
  role,
  hop_index: hopIndex,
  listen_port: 0,
  connect_ip: '',
  protocol: '',
  strategy: 'fifo',
  priority: 100,
});

export default function DirectTunnelsPage() {
  const queryClient = useQueryClient();
  const tunnelsQ = useQuery({ queryKey: qk.directTunnels, queryFn: listDirectTunnels });
  const clientsQ = useQuery({ queryKey: qk.clients, queryFn: listClients });

  const tunnels = useMemo(() => tunnelsQ.data ?? [], [tunnelsQ.data]);
  const clients = useMemo(() => clientsQ.data ?? [], [clientsQ.data]);

  const [sheetOpen, setSheetOpen] = useState(false);
  const [editing, setEditing] = useState<DirectTunnelRow | null>(null);
  const [name, setName] = useState('');
  const [protocol, setProtocol] = useState('tls');
  const [ipPref, setIpPref] = useState('auto');
  const [bandwidthLimit, setBandwidthLimit] = useState('');
  const [useCompression, setUseCompression] = useState(false);
  const [allowPrivateTargets, setAllowPrivateTargets] = useState(false);
  const [enabled, setEnabled] = useState(true);
  const [remark, setRemark] = useState('');
  const [nodes, setNodes] = useState<DirectTunnelNodeInput[]>([
    DEFAULT_NODE('entry', 0),
    DEFAULT_NODE('exit', 0),
  ]);

  const [deleteTarget, setDeleteTarget] = useState<DirectTunnelRow | null>(null);
  const [rotateTarget, setRotateTarget] = useState<DirectTunnelRow | null>(null);
  const [diagTarget, setDiagTarget] = useState<DirectTunnelRow | null>(null);
  const [diagAddr, setDiagAddr] = useState('');
  const [diagResult, setDiagResult] = useState<TunnelDiagnoseResult | null>(null);

  const invalidate = () => {
    void queryClient.invalidateQueries({ queryKey: qk.directTunnels });
    void queryClient.invalidateQueries({ queryKey: ['direct-forwards'] });
  };

  const saveMut = useMutation({
    mutationFn: (payload: UpsertDirectTunnelPayload) =>
      editing ? updateDirectTunnel(editing.id, payload) : createDirectTunnel(payload),
    onSuccess: () => {
      feedbackSuccess(editing ? '直连隧道已更新' : '直连隧道已创建');
      setSheetOpen(false);
      invalidate();
    },
    onError: (e: Error) => feedbackError(`保存失败: ${e.message}`),
  });

  const toggleMut = useMutation({
    mutationFn: ({ id, next }: { id: number; next: boolean }) =>
      next ? enableDirectTunnel(id) : disableDirectTunnel(id),
    onSuccess: invalidate,
    onError: (e: Error) => feedbackError(`操作失败: ${e.message}`),
  });

  const deleteMut = useMutation({
    mutationFn: (id: number) => deleteDirectTunnel(id),
    onSuccess: () => {
      feedbackSuccess('直连隧道已删除');
      setDeleteTarget(null);
      invalidate();
    },
    onError: (e: Error) => feedbackError(`删除失败: ${e.message}`),
  });

  const rotateMut = useMutation({
    mutationFn: (id: number) => rotateDirectTunnelSecrets(id),
    onSuccess: () => {
      feedbackSuccess('已触发零中断双密钥轮换（60s 后自动清理旧密钥）');
      setRotateTarget(null);
      invalidate();
    },
    onError: (e: Error) => feedbackError(`轮换失败: ${e.message}`),
  });

  const diagMut = useMutation({
    mutationFn: ({ id, target }: { id: number; target?: string }) =>
      diagnoseDirectTunnel(id, target),
    onSuccess: (res) => setDiagResult(res),
    onError: (e: Error) => feedbackError(`诊断失败: ${e.message}`),
  });

  function openCreate() {
    setEditing(null);
    setName('');
    setProtocol('tls');
    setIpPref('auto');
    setBandwidthLimit('');
    setUseCompression(false);
    setAllowPrivateTargets(false);
    setEnabled(true);
    setRemark('');
    setNodes([
      { ...DEFAULT_NODE('entry', 0), client_id: clients[0]?.id ?? '' },
      { ...DEFAULT_NODE('exit', 0), client_id: clients[1]?.id ?? '' },
    ]);
    setSheetOpen(true);
  }

  function openEdit(row: DirectTunnelRow) {
    setEditing(row);
    setName(row.name);
    setProtocol(row.protocol);
    setIpPref(row.ip_preference);
    setBandwidthLimit(row.bandwidth_limit);
    setUseCompression(row.use_compression);
    setAllowPrivateTargets(row.allow_private_targets);
    setEnabled(row.enabled);
    setRemark(row.remark);
    setNodes(
      row.nodes.map((n) => ({
        client_id: n.client_id,
        role: (n.role === 'middle' || n.role === 'exit' ? n.role : 'entry') as
          | 'entry'
          | 'middle'
          | 'exit',
        hop_index: n.hop_index,
        listen_port: n.listen_port,
        connect_ip: n.connect_ip,
        protocol: n.protocol,
        strategy: n.strategy || 'fifo',
        priority: n.priority,
      })),
    );
    setSheetOpen(true);
  }

  function submitForm() {
    if (!name.trim()) {
      feedbackError('请输入隧道名称');
      return;
    }
    if (nodes.some((n) => !n.client_id)) {
      feedbackError('请为所有节点选择客户端');
      return;
    }
    const maxMiddleHop = nodes
      .filter((n) => n.role === 'middle')
      .reduce((acc, n) => Math.max(acc, n.hop_index), 0);
    const normalizedNodes = nodes.map((n) =>
      n.role === 'exit' ? { ...n, hop_index: maxMiddleHop + 1 } : n,
    );
    saveMut.mutate({
      name: name.trim(),
      enabled,
      protocol,
      ip_preference: ipPref,
      use_compression: useCompression,
      allow_private_targets: allowPrivateTargets,
      bandwidth_limit: bandwidthLimit.trim(),
      remark: remark.trim(),
      nodes: normalizedNodes,
    });
  }

  function updateNode(index: number, patch: Partial<DirectTunnelNodeInput>) {
    setNodes((prev) => prev.map((n, i) => (i === index ? { ...n, ...patch } : n)));
  }

  return (
    <div className="space-y-4">
      <TunnelHubLensBar />
      <PageHeader
        title="直连中转隧道"
        description="客户端到客户端加密直连转发，数据面完全绕开 rh-server，控制面瞬断不中断业务流量。"
        actions={
          <div className="flex items-center gap-2">
            <Button
              type="button"
              variant="outline"
              size="sm"
              onClick={() => void tunnelsQ.refetch()}
            >
              <RefreshCw className="size-3.5" />
              刷新
            </Button>
            <Button type="button" size="sm" onClick={openCreate}>
              <Plus className="size-3.5" />
              新建直连隧道
            </Button>
          </div>
        }
      />

      {tunnels.length === 0 ? (
        <EmptyState
          icon={<Waypoints className="size-6" />}
          title="暂无直连中转隧道"
          description="创建一条 Entry → Exit（或含 Middle 多跳）加密直连隧道，即可在其上挂载多条 TCP/UDP 业务转发规则。"
          action={
            <Button type="button" size="sm" onClick={openCreate}>
              <Plus className="size-3.5" />
              新建直连隧道
            </Button>
          }
        />
      ) : (
        <div className="grid gap-4 lg:grid-cols-2">
          {tunnels.map((t) => (
            <Card key={t.id} className="border-border/80">
              <CardHeader className="flex flex-row items-start justify-between gap-3 pb-3">
                <div className="min-w-0 space-y-1">
                  <div className="flex flex-wrap items-center gap-2">
                    <span className="truncate font-semibold">{t.name}</span>
                    <Badge variant="outline" className="rh-mono text-[11px] uppercase">
                      {t.protocol}
                    </Badge>
                    <StatusBadge
                      signal={tunnelStatusSignal(t.runtime_status)}
                      text={t.runtime_status}
                    />
                  </div>
                  {t.runtime_message ? (
                    <p className="text-xs text-destructive">{t.runtime_message}</p>
                  ) : t.remark ? (
                    <p className="text-xs text-muted-foreground">{t.remark}</p>
                  ) : null}
                </div>
                <Switch
                  checked={t.enabled}
                  aria-label={`${t.name} 启用`}
                  onCheckedChange={(next) => toggleMut.mutate({ id: t.id, next })}
                />
              </CardHeader>
              <CardContent className="space-y-3 text-xs">
                <div className="space-y-1.5 rounded-xl border border-border/70 bg-muted/25 p-3">
                  {t.nodes.map((n) => (
                    <div
                      key={n.id}
                      className="flex flex-wrap items-center justify-between gap-2 text-xs"
                    >
                      <div className="flex items-center gap-2">
                        <Badge variant="secondary" className="rh-mono text-[10px]">
                          {n.role}#{n.hop_index}
                        </Badge>
                        <span className="font-medium">{n.client_name}</span>
                        {!n.client_online ? (
                          <span className="text-muted-foreground">(离线)</span>
                        ) : !n.supports_direct_tunnel ? (
                          <span className="text-amber-600 dark:text-amber-400">(客户端旧版)</span>
                        ) : null}
                      </div>
                      <Mono className="text-muted-foreground">
                        {n.role === 'entry'
                          ? `策略:${n.strategy || 'fifo'}`
                          : `:${n.listen_port}${n.port_auto ? ' (自动)' : ''} · v${n.auth_version}`}
                      </Mono>
                    </div>
                  ))}
                </div>

                <div className="flex flex-wrap items-center justify-between gap-2 pt-1">
                  <div className="flex flex-wrap items-center gap-2 text-muted-foreground">
                    <span>
                      限速 <Mono>{t.bandwidth_limit || '不限'}</Mono>
                    </span>
                    <span>·</span>
                    <Link
                      to={`${ROUTES.forwards}?tunnel=${t.id}`}
                      className="inline-flex items-center gap-1 font-medium text-primary hover:underline"
                    >
                      <Route className="size-3.5" />
                      {t.forward_count} 条转发规则
                    </Link>
                  </div>
                  <div className="flex flex-wrap items-center gap-1">
                    <Button
                      type="button"
                      variant="ghost"
                      size="sm"
                      onClick={() => {
                        setDiagTarget(t);
                        setDiagAddr('');
                        setDiagResult(null);
                      }}
                    >
                      <Activity className="size-3.5" />
                      诊断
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
                    <Button type="button" variant="ghost" size="sm" onClick={() => openEdit(t)}>
                      编辑
                    </Button>
                    <Button
                      type="button"
                      variant="ghost"
                      size="sm"
                      className="text-destructive"
                      onClick={() => setDeleteTarget(t)}
                    >
                      <Trash2 className="size-3.5" />
                    </Button>
                  </div>
                </div>
              </CardContent>
            </Card>
          ))}
        </div>
      )}

      <Sheet open={sheetOpen} onOpenChange={(o) => !saveMut.isPending && setSheetOpen(o)}>
        <SheetContent side="right" className="flex w-full flex-col gap-0 p-0 sm:max-w-xl">
          <SheetHeader className="border-b border-border/80 px-6 py-4">
            <SheetTitle>{editing ? '编辑直连隧道' : '新建直连隧道'}</SheetTitle>
            <SheetDescription>
              默认使用 TLS 加密载体与 PEER_CERT 零配置防 MITM；端口填 0 则按节点端口池自动分配。
            </SheetDescription>
          </SheetHeader>
          <div className="flex-1 space-y-4 overflow-y-auto px-6 py-4">
            <div className="grid gap-3 sm:grid-cols-2">
              <div className="space-y-1.5">
                <Label htmlFor="dt-name">隧道名称</Label>
                <Input
                  id="dt-name"
                  value={name}
                  onChange={(e) => setName(e.target.value)}
                  placeholder="hk-to-jp-tls"
                />
              </div>
              <div className="space-y-1.5">
                <Label htmlFor="dt-proto">默认载体协议</Label>
                <select
                  id="dt-proto"
                  value={protocol}
                  onChange={(e) => setProtocol(e.target.value)}
                  className="h-9 w-full rounded-md border border-input bg-background px-3 text-sm"
                >
                  <option value="tls">TLS (默认，内存自签+防 MITM)</option>
                  <option value="quic">QUIC (UDP 加密)</option>
                  <option value="wss">WSS (WebSocket TLS)</option>
                  <option value="ws">WS</option>
                  <option value="kcp">KCP (UDP)</option>
                  <option value="tcp">TCP (明文内网高速)</option>
                </select>
              </div>
              <div className="space-y-1.5">
                <Label htmlFor="dt-ippref">拨号地址偏好</Label>
                <select
                  id="dt-ippref"
                  value={ipPref}
                  onChange={(e) => setIpPref(e.target.value)}
                  className="h-9 w-full rounded-md border border-input bg-background px-3 text-sm"
                >
                  <option value="auto">自动 (auto)</option>
                  <option value="v4">优先 IPv4</option>
                  <option value="v6">优先 IPv6</option>
                </select>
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
            </div>

            <div className="grid gap-2 sm:grid-cols-2">
              <div className="flex items-center justify-between rounded-lg border border-border/70 p-3">
                <Label htmlFor="dt-comp">启用压缩</Label>
                <Switch
                  id="dt-comp"
                  checked={useCompression}
                  onCheckedChange={setUseCompression}
                />
              </div>
              <div className="flex items-center justify-between rounded-lg border border-border/70 p-3">
                <Label htmlFor="dt-priv">允许私网目标</Label>
                <Switch
                  id="dt-priv"
                  checked={allowPrivateTargets}
                  onCheckedChange={setAllowPrivateTargets}
                />
              </div>
            </div>

            <div className="space-y-2">
              <div className="flex items-center justify-between">
                <Label>隧道节点链路（Entry → Middle* → Exit）</Label>
                <div className="flex items-center gap-1">
                  <Button
                    type="button"
                    size="sm"
                    variant="outline"
                    onClick={() =>
                      setNodes((p) => {
                        const nextMidHop =
                          p
                            .filter((n) => n.role === 'middle')
                            .reduce((acc, n) => Math.max(acc, n.hop_index), 0) + 1;
                        return [
                          ...p.map((n) => (n.role === 'exit' ? { ...n, hop_index: 0 } : n)),
                          DEFAULT_NODE('middle', nextMidHop),
                        ];
                      })
                    }
                  >
                    + 中继
                  </Button>
                  <Button
                    type="button"
                    size="sm"
                    variant="outline"
                    onClick={() => setNodes((p) => [...p, DEFAULT_NODE('exit', 0)])}
                  >
                    + 备出口
                  </Button>
                </div>
              </div>
              <div className="space-y-2">
                {nodes.map((node, idx) => (
                  <div
                    key={idx}
                    className="grid gap-2 rounded-xl border border-border/80 bg-muted/20 p-3 sm:grid-cols-12"
                  >
                    <select
                      aria-label={`节点 ${idx + 1} 角色`}
                      value={node.role}
                      onChange={(e) => {
                        const r = e.target.value as 'entry' | 'middle' | 'exit';
                        updateNode(idx, {
                          role: r,
                          hop_index: r === 'entry' ? 0 : r === 'middle' ? 1 : 0,
                        });
                      }}
                      className="h-8 rounded-md border border-input bg-background px-2 text-xs sm:col-span-3"
                    >
                      <option value="entry">entry (入口)</option>
                      <option value="middle">middle (中继)</option>
                      <option value="exit">exit (出口)</option>
                    </select>
                    <select
                      aria-label={`节点 ${idx + 1} 客户端`}
                      value={node.client_id}
                      onChange={(e) => updateNode(idx, { client_id: e.target.value })}
                      className="h-8 rounded-md border border-input bg-background px-2 text-xs sm:col-span-5"
                    >
                      <option value="">选择客户端…</option>
                      {clients.map((c) => (
                        <option key={c.id} value={c.id}>
                          {c.name} {c.online ? '(在线)' : '(离线)'}
                        </option>
                      ))}
                    </select>
                    {node.role === 'entry' ? (
                      <select
                        aria-label={`节点 ${idx + 1} 选路策略`}
                        value={node.strategy || 'fifo'}
                        onChange={(e) => updateNode(idx, { strategy: e.target.value })}
                        className="h-8 rounded-md border border-input bg-background px-2 text-xs sm:col-span-3"
                      >
                        <option value="fifo">主备 (fifo)</option>
                        <option value="round">轮询 (round)</option>
                        <option value="rand">随机 (rand)</option>
                        <option value="best_rtt">最低延迟 (best_rtt)</option>
                      </select>
                    ) : (
                      <Input
                        type="number"
                        min={0}
                        max={65535}
                        value={node.listen_port ?? 0}
                        onChange={(e) =>
                          updateNode(idx, { listen_port: Number(e.target.value) || 0 })
                        }
                        placeholder="端口(0自动)"
                        className="h-8 text-xs sm:col-span-3"
                      />
                    )}
                    <Button
                      type="button"
                      variant="ghost"
                      size="icon-xs"
                      disabled={nodes.length <= 2}
                      onClick={() => setNodes((p) => p.filter((_, i) => i !== idx))}
                      className="sm:col-span-1"
                    >
                      <Trash2 className="size-3.5" />
                    </Button>
                    {node.role !== 'entry' ? (
                      <div className="grid gap-2 sm:col-span-12 sm:grid-cols-4">
                        <div className="space-y-1">
                          <Label className="text-[11px] text-muted-foreground">直连 IP 覆盖</Label>
                          <Input
                            value={node.connect_ip ?? ''}
                            onChange={(e) => updateNode(idx, { connect_ip: e.target.value })}
                            placeholder="留空自动解析"
                            className="h-8 text-xs"
                          />
                        </div>
                        <div className="space-y-1">
                          <Label className="text-[11px] text-muted-foreground">节点协议覆盖</Label>
                          <select
                            aria-label="节点协议覆盖"
                            value={node.protocol ?? ''}
                            onChange={(e) => updateNode(idx, { protocol: e.target.value })}
                            className="h-8 w-full rounded-md border border-input bg-background px-2 text-xs"
                          >
                            <option value="">跟随隧道默认</option>
                            <option value="tls">tls</option>
                            <option value="quic">quic</option>
                            <option value="kcp">kcp</option>
                            <option value="ws">ws</option>
                            <option value="wss">wss</option>
                            <option value="tcp">tcp</option>
                          </select>
                        </div>
                        <div className="space-y-1">
                          <Label className="text-[11px] text-muted-foreground">
                            跳号 (exit 填 0 自动对齐)
                          </Label>
                          <Input
                            type="number"
                            min={0}
                            max={8}
                            value={node.hop_index}
                            onChange={(e) => {
                              const parsed = Number(e.target.value);
                              updateNode(idx, { hop_index: Number.isNaN(parsed) ? 0 : parsed });
                            }}
                            placeholder="hop_index"
                            className="h-8 text-xs"
                          />
                        </div>
                        <div className="space-y-1">
                          <Label className="text-[11px] text-muted-foreground">
                            优先级 (越小越先)
                          </Label>
                          <Input
                            type="number"
                            value={node.priority ?? 100}
                            onChange={(e) => {
                              const raw = e.target.value.trim();
                              const parsed = raw === '' ? 100 : Number(raw);
                              updateNode(idx, {
                                priority: Number.isNaN(parsed) ? 100 : parsed,
                              });
                            }}
                            placeholder="100"
                            className="h-8 text-xs"
                          />
                        </div>
                      </div>
                    ) : null}
                  </div>
                ))}
              </div>
            </div>

            <div className="space-y-1.5">
              <Label htmlFor="dt-remark">备注</Label>
              <Textarea
                id="dt-remark"
                rows={2}
                value={remark}
                onChange={(e) => setRemark(e.target.value)}
                placeholder="可选说明"
              />
            </div>
          </div>
          <SheetFooter className="flex-row justify-end gap-2 border-t border-border/80 px-6 py-4">
            <Button type="button" variant="outline" onClick={() => setSheetOpen(false)}>
              取消
            </Button>
            <Button type="button" disabled={saveMut.isPending} onClick={submitForm}>
              {saveMut.isPending ? <Loader2 className="size-4 animate-spin" /> : null}
              保存
            </Button>
          </SheetFooter>
        </SheetContent>
      </Sheet>

      <Dialog open={diagTarget !== null} onOpenChange={(o) => !o && setDiagTarget(null)}>
        <DialogContent className="sm:max-w-lg">
          <DialogHeader>
            <DialogTitle>分段连通性诊断 · {diagTarget?.name}</DialogTitle>
            <DialogDescription>
              探测各跳直连载体握手与 RTT；可选输入出口目标 host:port 测试最终连通性。
            </DialogDescription>
          </DialogHeader>
          <div className="space-y-3">
            <div className="flex items-center gap-2">
              <Input
                value={diagAddr}
                onChange={(e) => setDiagAddr(e.target.value)}
                placeholder="可选出口目标，如 example.com:443"
              />
              <Button
                type="button"
                disabled={diagMut.isPending || !diagTarget}
                onClick={() =>
                  diagTarget &&
                  diagMut.mutate({ id: diagTarget.id, target: diagAddr.trim() || undefined })
                }
              >
                {diagMut.isPending ? <Loader2 className="size-4 animate-spin" /> : '开始探测'}
              </Button>
            </div>
            {diagResult ? (
              <div className="space-y-2 rounded-xl border border-border/80 bg-muted/20 p-3 text-xs">
                {diagResult.nodes.map((n) => (
                  <div key={n.client_id} className="space-y-1 border-b border-border/50 pb-2 last:border-0 last:pb-0">
                    <div className="flex items-center justify-between">
                      <span className="font-medium">
                        {n.role}#{n.hop_index} · {n.client_name}
                      </span>
                      <StatusBadge
                        signal={n.status === 'ok' ? 'ok' : n.status === 'offline' ? 'off' : 'error'}
                        text={`${n.status} · ${n.message}`}
                      />
                    </div>
                    {n.results.map((r, i) => (
                      <div key={i} className="flex items-center justify-between text-muted-foreground">
                        <Mono>{r.addr}</Mono>
                        <Mono>{r.ok ? `${r.rtt_ms ?? 0}ms` : r.error || 'failed'}</Mono>
                      </div>
                    ))}
                  </div>
                ))}
              </div>
            ) : null}
          </div>
          <DialogFooter>
            <Button type="button" variant="outline" onClick={() => setDiagTarget(null)}>
              关闭
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <ConfirmDialog
        destructive
        open={rotateTarget !== null}
        onOpenChange={(o) => !o && setRotateTarget(null)}
        title={`轮换 ${rotateTarget?.name ?? ''} 的直连隧道密钥?`}
        description="服务端将采用双密钥窗口平滑轮换全部中继节点密钥，存量业务连接零中断，60 秒后自动清理旧密钥。"
        confirmText="确认轮换"
        onConfirm={async () => {
          if (rotateTarget) await rotateMut.mutateAsync(rotateTarget.id);
        }}
      />

      <ConfirmDialog
        destructive
        open={deleteTarget !== null}
        onOpenChange={(o) => !o && setDeleteTarget(null)}
        title={`删除直连隧道 ${deleteTarget?.name ?? ''}?`}
        description="将级联删除该隧道下的全部直连转发规则并停止相关节点监听。"
        confirmText="确认删除"
        onConfirm={async () => {
          if (deleteTarget) await deleteMut.mutateAsync(deleteTarget.id);
        }}
      />
    </div>
  );
}
