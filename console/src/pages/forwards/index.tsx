import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Loader2, Plus, RefreshCw, RotateCcw, Route, Shuffle, Trash2 } from 'lucide-react';
import { useMemo, useState } from 'react';
import { useSearchParams } from 'react-router';

import {
  createDirectForward,
  deleteDirectForward,
  disableDirectForward,
  enableDirectForward,
  listDirectForwards,
  listDirectTunnels,
  reallocateDirectForwardPort,
  resetDirectForwardTraffic,
  updateDirectForward,
} from '@/api/rabbithole';
import type { DirectForwardRow, UpsertDirectForwardPayload } from '@/api/rabbithole';
import { ConfirmDialog } from '@/components/confirm-dialog';
import { EmptyState } from '@/components/empty-state';
import { Mono } from '@/components/mono';
import { PageHeader } from '@/components/page-header';
import { TunnelHubLensBar } from '@/components/proxy-list-page';
import { StatusBadge } from '@/components/status-badge';
import { Badge } from '@/components/ui/badge';
import { Button } from '@/components/ui/button';
import { Card, CardContent } from '@/components/ui/card';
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
import { parseRemoteAddrs, tunnelStatusSignal } from '@/features/direct-tunnel/helpers';
import { feedbackError, feedbackSuccess } from '@/lib/feedback';
import { fmtBytes } from '@/lib/format';
import { qk } from '@/lib/query-keys';

export default function DirectForwardsPage() {
  const queryClient = useQueryClient();
  const [searchParams, setSearchParams] = useSearchParams();
  const filterTunnelId = searchParams.get('tunnel') ? Number(searchParams.get('tunnel')) : undefined;

  const tunnelsQ = useQuery({ queryKey: qk.directTunnels, queryFn: listDirectTunnels });
  const forwardsQ = useQuery({
    queryKey: qk.directForwards(filterTunnelId),
    queryFn: () =>
      listDirectForwards(filterTunnelId ? { tunnel_id: filterTunnelId } : undefined),
    refetchInterval: 10_000,
  });

  const tunnels = useMemo(() => tunnelsQ.data ?? [], [tunnelsQ.data]);
  const forwards = useMemo(() => forwardsQ.data ?? [], [forwardsQ.data]);

  const [sheetOpen, setSheetOpen] = useState(false);
  const [editing, setEditing] = useState<DirectForwardRow | null>(null);
  const [tunnelId, setTunnelId] = useState<number>(0);
  const [name, setName] = useState('');
  const [protocol, setProtocol] = useState('tcp+udp');
  const [listenIp, setListenIp] = useState('');
  const [listenPort, setListenPort] = useState<number>(0);
  const [remoteText, setRemoteText] = useState('');
  const [targetStrategy, setTargetStrategy] = useState('fifo');
  const [proxyProtoIn, setProxyProtoIn] = useState('none');
  const [proxyProtoOut, setProxyProtoOut] = useState('none');
  const [bandwidthLimit, setBandwidthLimit] = useState('');
  const [maxConns, setMaxConns] = useState<number>(0);
  const [enabled, setEnabled] = useState(true);
  const [remark, setRemark] = useState('');

  const [deleteTarget, setDeleteTarget] = useState<DirectForwardRow | null>(null);

  const invalidate = () => {
    void queryClient.invalidateQueries({ queryKey: ['direct-forwards'] });
    void queryClient.invalidateQueries({ queryKey: qk.directTunnels });
  };

  const saveMut = useMutation({
    mutationFn: (payload: UpsertDirectForwardPayload) =>
      editing ? updateDirectForward(editing.id, payload) : createDirectForward(payload),
    onSuccess: () => {
      feedbackSuccess(editing ? '转发规则已更新' : '转发规则已创建');
      setSheetOpen(false);
      invalidate();
    },
    onError: (e: Error) => feedbackError(`保存失败: ${e.message}`),
  });

  const toggleMut = useMutation({
    mutationFn: ({ id, next }: { id: number; next: boolean }) =>
      next ? enableDirectForward(id) : disableDirectForward(id),
    onSuccess: invalidate,
    onError: (e: Error) => feedbackError(`操作失败: ${e.message}`),
  });

  const reallocMut = useMutation({
    mutationFn: (id: number) => reallocateDirectForwardPort(id),
    onSuccess: (row) => {
      feedbackSuccess(`已重新分配端口 :${row.listen_port}`);
      invalidate();
    },
    onError: (e: Error) => feedbackError(`重分配失败: ${e.message}`),
  });

  const resetTrafficMut = useMutation({
    mutationFn: (id: number) => resetDirectForwardTraffic(id),
    onSuccess: () => {
      feedbackSuccess('累计流量已清零');
      invalidate();
    },
    onError: (e: Error) => feedbackError(`清零失败: ${e.message}`),
  });

  const deleteMut = useMutation({
    mutationFn: (id: number) => deleteDirectForward(id),
    onSuccess: () => {
      feedbackSuccess('转发规则已删除');
      setDeleteTarget(null);
      invalidate();
    },
    onError: (e: Error) => feedbackError(`删除失败: ${e.message}`),
  });

  function openCreate() {
    setEditing(null);
    setTunnelId(filterTunnelId || tunnels[0]?.id || 0);
    setName('');
    setProtocol('tcp+udp');
    setListenIp('');
    setListenPort(0);
    setRemoteText('');
    setTargetStrategy('fifo');
    setProxyProtoIn('none');
    setProxyProtoOut('none');
    setBandwidthLimit('');
    setMaxConns(0);
    setEnabled(true);
    setRemark('');
    setSheetOpen(true);
  }

  function openEdit(row: DirectForwardRow) {
    setEditing(row);
    setTunnelId(row.tunnel_id);
    setName(row.name);
    setProtocol(row.protocol);
    setListenIp(row.listen_ip);
    setListenPort(row.listen_port);
    setRemoteText(row.remote_addrs.join('\n'));
    setTargetStrategy(row.target_strategy);
    setProxyProtoIn(row.proxy_proto_in);
    setProxyProtoOut(row.proxy_proto_out);
    setBandwidthLimit(row.bandwidth_limit);
    setMaxConns(row.max_conns);
    setEnabled(row.enabled);
    setRemark(row.remark);
    setSheetOpen(true);
  }

  function submitForm() {
    const addrs = parseRemoteAddrs(remoteText);
    if (!tunnelId) {
      feedbackError('请先选择所属直连隧道');
      return;
    }
    if (!name.trim() || addrs.length === 0) {
      feedbackError('请输入规则名称与至少一个目标地址');
      return;
    }
    saveMut.mutate({
      tunnel_id: tunnelId,
      name: name.trim(),
      enabled,
      protocol,
      listen_ip: listenIp.trim(),
      listen_port: listenPort,
      remote_addrs: addrs,
      target_strategy: targetStrategy,
      proxy_proto_in: proxyProtoIn,
      proxy_proto_out: proxyProtoOut,
      bandwidth_limit: bandwidthLimit.trim(),
      max_conns: maxConns,
      remark: remark.trim(),
    });
  }

  return (
    <div className="space-y-4">
      <TunnelHubLensBar />
      <PageHeader
        title="直连转发规则"
        description="挂在直连隧道上的动态端口转发规则，支持手动/自动端口分配、双桶限速与实时流量统计。"
        actions={
          <div className="flex flex-wrap items-center gap-2">
            <select
              aria-label="按直连隧道筛选"
              value={filterTunnelId ?? ''}
              onChange={(e) => {
                const v = e.target.value;
                if (v) setSearchParams({ tunnel: v });
                else setSearchParams({});
              }}
              className="h-8 rounded-md border border-input bg-background px-2.5 text-xs"
            >
              <option value="">全部直连隧道</option>
              {tunnels.map((t) => (
                <option key={t.id} value={t.id}>
                  {t.name}
                </option>
              ))}
            </select>
            <Button
              type="button"
              variant="outline"
              size="sm"
              onClick={() => void forwardsQ.refetch()}
            >
              <RefreshCw className="size-3.5" />
              刷新
            </Button>
            <Button type="button" size="sm" onClick={openCreate} disabled={tunnels.length === 0}>
              <Plus className="size-3.5" />
              新建转发规则
            </Button>
          </div>
        }
      />

      {forwards.length === 0 ? (
        <EmptyState
          icon={<Route className="size-6" />}
          title="暂无直连转发规则"
          description={
            tunnels.length === 0
              ? '请先在「直连隧道」页创建至少一条直连隧道。'
              : '监听端口填 0 即可自动从入口节点端口池中分配可用端口。'
          }
          action={
            tunnels.length > 0 ? (
              <Button type="button" size="sm" onClick={openCreate}>
                <Plus className="size-3.5" />
                新建转发规则
              </Button>
            ) : undefined
          }
        />
      ) : (
        <div className="space-y-3">
          {forwards.map((f) => (
            <Card key={f.id} className="border-border/80">
              <CardContent className="flex flex-col gap-3 p-4 sm:flex-row sm:items-center sm:justify-between">
                <div className="min-w-0 space-y-1">
                  <div className="flex flex-wrap items-center gap-2">
                    <span className="font-semibold">{f.name}</span>
                    <Badge variant="outline" className="rh-mono text-[11px]">
                      {f.tunnel_name || `#${f.tunnel_id}`}
                    </Badge>
                    <Badge variant="secondary" className="rh-mono text-[11px] uppercase">
                      {f.protocol}
                    </Badge>
                    <StatusBadge
                      signal={tunnelStatusSignal(f.runtime_status)}
                      text={f.runtime_status}
                    />
                  </div>
                  <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-xs text-muted-foreground">
                    <span>
                      入口监听{' '}
                      <Mono className="text-foreground">
                        {f.listen_ip || '默认'}:{f.listen_port}
                      </Mono>
                      {f.port_auto ? ' (自动)' : ''}
                    </span>
                    <span>→</span>
                    <Mono className="truncate text-foreground">{f.remote_addrs.join(', ')}</Mono>
                  </div>
                  <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-xs text-muted-foreground">
                    <span>
                      流量(入/出){' '}
                      <Mono className="text-foreground">
                        {fmtBytes(f.bytes_in)} / {fmtBytes(f.bytes_out)}
                      </Mono>
                    </span>
                    <span>
                      活跃连接{' '}
                      <Mono className="text-foreground">
                        {f.active_conns}
                        {f.max_conns > 0 ? ` / ${f.max_conns}` : ''}
                      </Mono>
                    </span>
                    {f.bandwidth_limit ? (
                      <span>
                        限速 <Mono>{f.bandwidth_limit}</Mono>
                      </span>
                    ) : null}
                  </div>
                  {f.runtime_message ? (
                    <p className="text-xs text-destructive">{f.runtime_message}</p>
                  ) : null}
                </div>

                <div className="flex flex-wrap items-center gap-1.5">
                  <Switch
                    checked={f.enabled}
                    aria-label={`${f.name} 启用`}
                    onCheckedChange={(next) => toggleMut.mutate({ id: f.id, next })}
                  />
                  <Button
                    type="button"
                    variant="ghost"
                    size="sm"
                    title="从入口端口池重新分配端口"
                    onClick={() => reallocMut.mutate(f.id)}
                  >
                    <Shuffle className="size-3.5" />
                    换口
                  </Button>
                  <Button
                    type="button"
                    variant="ghost"
                    size="sm"
                    title="清零累计流量"
                    onClick={() => resetTrafficMut.mutate(f.id)}
                  >
                    <RotateCcw className="size-3.5" />
                    清零
                  </Button>
                  <Button type="button" variant="ghost" size="sm" onClick={() => openEdit(f)}>
                    编辑
                  </Button>
                  <Button
                    type="button"
                    variant="ghost"
                    size="sm"
                    className="text-destructive"
                    onClick={() => setDeleteTarget(f)}
                  >
                    <Trash2 className="size-3.5" />
                  </Button>
                </div>
              </CardContent>
            </Card>
          ))}
        </div>
      )}

      <Sheet open={sheetOpen} onOpenChange={(o) => !saveMut.isPending && setSheetOpen(o)}>
        <SheetContent side="right" className="flex w-full flex-col gap-0 p-0 sm:max-w-lg">
          <SheetHeader className="border-b border-border/80 px-6 py-4">
            <SheetTitle>{editing ? '编辑直连转发规则' : '新建直连转发规则'}</SheetTitle>
            <SheetDescription>
              监听端口填 0 则按入口节点端口范围交集自动分配；每行可填一个目标 host:port。
            </SheetDescription>
          </SheetHeader>
          <div className="flex-1 space-y-4 overflow-y-auto px-6 py-4">
            <div className="grid gap-3 sm:grid-cols-2">
              <div className="space-y-1.5">
                <Label htmlFor="df-tunnel">所属直连隧道</Label>
                <select
                  id="df-tunnel"
                  value={tunnelId}
                  onChange={(e) => setTunnelId(Number(e.target.value))}
                  className="h-9 w-full rounded-md border border-input bg-background px-3 text-sm"
                >
                  <option value={0}>请选择隧道…</option>
                  {tunnels.map((t) => (
                    <option key={t.id} value={t.id}>
                      {t.name} ({t.protocol})
                    </option>
                  ))}
                </select>
              </div>
              <div className="space-y-1.5">
                <Label htmlFor="df-name">规则名称</Label>
                <Input
                  id="df-name"
                  value={name}
                  onChange={(e) => setName(e.target.value)}
                  placeholder="web-https"
                />
              </div>
              <div className="space-y-1.5">
                <Label htmlFor="df-proto">监听协议</Label>
                <select
                  id="df-proto"
                  value={protocol}
                  onChange={(e) => setProtocol(e.target.value)}
                  className="h-9 w-full rounded-md border border-input bg-background px-3 text-sm"
                >
                  <option value="tcp+udp">TCP + UDP</option>
                  <option value="tcp">仅 TCP</option>
                  <option value="udp">仅 UDP</option>
                </select>
              </div>
              <div className="space-y-1.5">
                <Label htmlFor="df-port">入口端口（0 = 自动分配）</Label>
                <Input
                  id="df-port"
                  type="number"
                  min={0}
                  max={65535}
                  value={listenPort}
                  onChange={(e) => setListenPort(Number(e.target.value) || 0)}
                />
              </div>
              <div className="space-y-1.5">
                <Label htmlFor="df-ip">监听 IP（留空继承节点）</Label>
                <Input
                  id="df-ip"
                  value={listenIp}
                  onChange={(e) => setListenIp(e.target.value)}
                  placeholder="0.0.0.0"
                />
              </div>
              <div className="space-y-1.5">
                <Label htmlFor="df-strat">多目标选路</Label>
                <select
                  id="df-strat"
                  value={targetStrategy}
                  onChange={(e) => setTargetStrategy(e.target.value)}
                  className="h-9 w-full rounded-md border border-input bg-background px-3 text-sm"
                >
                  <option value="fifo">顺序主备 (fifo)</option>
                  <option value="round">轮询 (round)</option>
                  <option value="rand">随机 (rand)</option>
                </select>
              </div>
            </div>

            <div className="space-y-1.5">
              <Label htmlFor="df-targets">出口目标地址（每行或逗号分隔，host:port）</Label>
              <Textarea
                id="df-targets"
                rows={3}
                value={remoteText}
                onChange={(e) => setRemoteText(e.target.value)}
                placeholder={'93.184.216.34:443\n93.184.216.35:443'}
              />
            </div>

            <div className="grid gap-3 sm:grid-cols-2">
              <div className="space-y-1.5">
                <Label htmlFor="df-bw">规则带宽限速</Label>
                <Input
                  id="df-bw"
                  value={bandwidthLimit}
                  onChange={(e) => setBandwidthLimit(e.target.value)}
                  placeholder="留空不限，如 10MB"
                />
              </div>
              <div className="space-y-1.5">
                <Label htmlFor="df-mc">最大并发连接数（0 = 不限）</Label>
                <Input
                  id="df-mc"
                  type="number"
                  min={0}
                  value={maxConns}
                  onChange={(e) => setMaxConns(Number(e.target.value) || 0)}
                />
              </div>
              <div className="space-y-1.5">
                <Label htmlFor="df-ppin">入站 PROXY protocol</Label>
                <select
                  id="df-ppin"
                  value={proxyProtoIn}
                  onChange={(e) => setProxyProtoIn(e.target.value)}
                  className="h-9 w-full rounded-md border border-input bg-background px-3 text-sm"
                >
                  <option value="none">关闭</option>
                  <option value="v1">v1</option>
                  <option value="v2">v2</option>
                </select>
              </div>
              <div className="space-y-1.5">
                <Label htmlFor="df-ppout">出站 PROXY protocol</Label>
                <select
                  id="df-ppout"
                  value={proxyProtoOut}
                  onChange={(e) => setProxyProtoOut(e.target.value)}
                  className="h-9 w-full rounded-md border border-input bg-background px-3 text-sm"
                >
                  <option value="none">关闭</option>
                  <option value="v1">v1</option>
                  <option value="v2">v2</option>
                </select>
              </div>
            </div>

            <div className="space-y-1.5">
              <Label htmlFor="df-remark">备注</Label>
              <Input
                id="df-remark"
                value={remark}
                onChange={(e) => setRemark(e.target.value)}
                placeholder="可选备注"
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

      <ConfirmDialog
        destructive
        open={deleteTarget !== null}
        onOpenChange={(o) => !o && setDeleteTarget(null)}
        title={`删除转发规则 ${deleteTarget?.name ?? ''}?`}
        description="删除后入口节点将立即停止监听该端口。"
        confirmText="确认删除"
        onConfirm={async () => {
          if (deleteTarget) await deleteMut.mutateAsync(deleteTarget.id);
        }}
      />
    </div>
  );
}
