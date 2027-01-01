import { useMutation, useQueryClient } from '@tanstack/react-query';
import {
  AlertTriangle,
  ArrowDown,
  ArrowRight,
  ArrowUp,
  ChevronDown,
  Loader2,
  Waypoints,
  X,
} from 'lucide-react';
import { useMemo, useState } from 'react';

import { createDirectForward, updateDirectForward } from '@/api/rabbithole';
import type {
  ClientRow,
  DirectForwardRow,
  DirectTunnelRow,
  UpsertDirectForwardPayload,
} from '@/api/rabbithole';
import { Mono } from '@/components/mono';
import { Button } from '@/components/ui/button';
import { Collapsible, CollapsibleContent, CollapsibleTrigger } from '@/components/ui/collapsible';
import { Input } from '@/components/ui/input';
import { Label } from '@/components/ui/label';
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select';
import { Separator } from '@/components/ui/separator';
import {
  Sheet,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet';
import { Textarea } from '@/components/ui/textarea';
import {
  formatBindEndpoint,
  intersectEntryPortRanges,
  parseRemoteAddrs,
} from '@/features/direct-tunnel/helpers';
import { feedbackError, feedbackSuccess } from '@/lib/feedback';
import { qk } from '@/lib/query-keys';
import { cn } from '@/lib/utils';

export interface DirectForwardSheetProps {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  tunnels: DirectTunnelRow[];
  clients: ClientRow[];
  editing: DirectForwardRow | null;
  defaultTunnelId?: number;
}

/** 共用直连转发规则抽屉：打开时挂载内部表单，天然随 key 初始化状态，无 effect 级联渲染。 */
export function DirectForwardSheet({
  open,
  onOpenChange,
  tunnels,
  clients,
  editing,
  defaultTunnelId,
}: DirectForwardSheetProps) {
  const [isSaving, setIsSaving] = useState(false);
  const formKey = editing
    ? `edit-${editing.id}-${editing.updated_at}`
    : `new-${defaultTunnelId ?? tunnels[0]?.id ?? 0}`;

  return (
    <Sheet open={open} onOpenChange={(o) => !isSaving && onOpenChange(o)}>
      <SheetContent side="right" className="flex w-full flex-col gap-0 p-0 sm:max-w-2xl">
        {open ? (
          <DirectForwardSheetBody
            key={formKey}
            tunnels={tunnels}
            clients={clients}
            editing={editing}
            defaultTunnelId={defaultTunnelId}
            onClose={() => onOpenChange(false)}
            onSavingChange={setIsSaving}
          />
        ) : null}
      </SheetContent>
    </Sheet>
  );
}

function DirectForwardSheetBody({
  tunnels,
  clients,
  editing,
  defaultTunnelId,
  onClose,
  onSavingChange,
}: {
  tunnels: DirectTunnelRow[];
  clients: ClientRow[];
  editing: DirectForwardRow | null;
  defaultTunnelId?: number;
  onClose: () => void;
  onSavingChange: (saving: boolean) => void;
}) {
  const queryClient = useQueryClient();

  const [tunnelId, setTunnelId] = useState<number>(
    editing ? editing.tunnel_id : defaultTunnelId || tunnels[0]?.id || 0,
  );
  const [name, setName] = useState(editing?.name ?? '');
  const [protocol, setProtocol] = useState(editing?.protocol ?? 'tcp+udp');
  const [listenIp, setListenIp] = useState(editing?.listen_ip ?? '');
  const [listenPort, setListenPort] = useState<number>(editing?.listen_port ?? 0);
  const [remoteText, setRemoteText] = useState(editing ? editing.remote_addrs.join('\n') : '');
  const [targetStrategy, setTargetStrategy] = useState(editing?.target_strategy ?? 'fifo');
  const [proxyProtoIn, setProxyProtoIn] = useState(editing?.proxy_proto_in ?? 'none');
  const [proxyProtoOut, setProxyProtoOut] = useState(editing?.proxy_proto_out ?? 'none');
  const [bandwidthLimit, setBandwidthLimit] = useState(editing?.bandwidth_limit ?? '');
  const [maxConns, setMaxConns] = useState<number>(editing?.max_conns ?? 0);
  const [enabled] = useState(editing ? editing.enabled : true);
  const [remark, setRemark] = useState(editing?.remark ?? '');
  const [preferredExitClientIds, setPreferredExitClientIds] = useState<string[]>(
    editing?.preferred_exit_client_ids ?? [],
  );
  const [advancedOpen, setAdvancedOpen] = useState(() =>
    Boolean(
      editing &&
        (editing.listen_ip ||
          editing.target_strategy !== 'fifo' ||
          editing.proxy_proto_in !== 'none' ||
          editing.proxy_proto_out !== 'none' ||
          editing.bandwidth_limit ||
          editing.max_conns > 0 ||
          editing.remark),
    ),
  );

  const saveMut = useMutation({
    mutationFn: async (payload: UpsertDirectForwardPayload) => {
      onSavingChange(true);
      try {
        return editing ? await updateDirectForward(editing.id, payload) : await createDirectForward(payload);
      } finally {
        onSavingChange(false);
      }
    },
    onSuccess: () => {
      feedbackSuccess(editing ? '转发规则已更新' : '转发规则已创建');
      onClose();
      void queryClient.invalidateQueries({ queryKey: ['direct-forwards'] });
      void queryClient.invalidateQueries({ queryKey: qk.directTunnels });
    },
    onError: (e: Error) => feedbackError(`保存失败: ${e.message}`),
  });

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
    if (!Number.isInteger(listenPort) || listenPort < 0 || listenPort > 65535) {
      feedbackError('入口监听端口须为 0–65535 的整数');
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
      preferred_exit_client_ids: preferredExitClientIds,
    });
  }

  const selectedTunnel = tunnels.find((t) => t.id === tunnelId);
  const clientById = useMemo(() => new Map(clients.map((c) => [c.id, c])), [clients]);
  const tunnelEntries = useMemo(
    () => (selectedTunnel?.nodes ?? []).filter((n) => n.role === 'entry'),
    [selectedTunnel],
  );
  const tunnelExits = useMemo(
    () => (selectedTunnel?.nodes ?? []).filter((n) => n.role === 'exit'),
    [selectedTunnel],
  );
  const tunnelExitByClientId = useMemo(
    () => new Map(tunnelExits.map((n) => [n.client_id, n])),
    [tunnelExits],
  );
  const availablePreferredExits = useMemo(
    () => tunnelExits.filter((n) => !preferredExitClientIds.includes(n.client_id)),
    [tunnelExits, preferredExitClientIds],
  );
  const showPreferredExits = tunnelExits.length >= 2 || preferredExitClientIds.length > 0;

  function movePreferredExit(index: number, delta: -1 | 1) {
    const target = index + delta;
    if (target < 0 || target >= preferredExitClientIds.length) return;
    setPreferredExitClientIds((prev) => {
      const next = [...prev];
      const [item] = next.splice(index, 1);
      next.splice(target, 0, item);
      return next;
    });
  }
  const isMultiEntry = tunnelEntries.length > 1;
  const entryPortIntersection = useMemo(() => {
    if (!isMultiEntry) return null;
    return intersectEntryPortRanges(
      tunnelEntries.map((en) => clientById.get(en.client_id)?.port_range),
    );
  }, [isMultiEntry, tunnelEntries, clientById]);
  const listenIpTrim = listenIp.trim();
  const listenIpClean = listenIpTrim.replace(/^\[+|\]+$/g, '');
  const specificListenIpOnMulti =
    isMultiEntry &&
    listenIpTrim.length > 0 &&
    listenIpClean !== '0.0.0.0' &&
    listenIpClean !== '::';

  const previewTargets = parseRemoteAddrs(remoteText);
  const previewHostFmt = listenIpTrim
    ? listenIpClean.includes(':')
      ? `[${listenIpClean}]`
      : listenIpTrim
    : '节点默认';
  const previewIngress =
    listenPort > 0
      ? formatBindEndpoint(listenIpTrim || '节点默认', listenPort)
      : `${previewHostFmt}:自动分配`;
  const previewEntryLabel =
    tunnelEntries.length === 0
      ? '入口监听'
      : tunnelEntries.length === 1
        ? `入口 · ${tunnelEntries[0].client_name}`
        : `入口 · ${tunnelEntries[0].client_name} +${tunnelEntries.length - 1}`;

  return (
    <>
      <SheetHeader className="border-b border-border/80 bg-muted/30 px-6 py-4 pr-11">
        <div className="flex items-center gap-2 text-xs font-medium text-primary">
          <Waypoints className="size-3.5" />
          <span>FORWARD RULE</span>
        </div>
        <SheetTitle className="text-base sm:text-lg">
          {editing ? `编辑转发端口: ${editing.name}` : '添加转发端口'}
        </SheetTitle>
        <SheetDescription className="text-xs sm:text-sm">
          {isMultiEntry
            ? `该隧道含 ${tunnelEntries.length} 个入口节点，本规则将同步下发至全部入口；端口留空将从各入口端口范围交集中自动分配。`
            : '入口端口留空自动从入口节点端口池分配；多个出口目标按行填写。'}
        </SheetDescription>

        {/* 实时转发流向预览条 */}
        <div className="mt-2 grid grid-cols-[1fr_auto_1fr_auto_1fr] items-center gap-2 rounded-xl border border-primary/20 bg-background/90 px-3.5 py-2.5 text-xs shadow-2xs">
          <div className="min-w-0">
            <div className="truncate text-[10px] text-muted-foreground">{previewEntryLabel}</div>
            <Mono className="mt-0.5 block truncate font-semibold text-foreground">
              {previewIngress}
            </Mono>
          </div>
          <div className="flex flex-col items-center text-primary">
            <span className="rh-mono rounded bg-primary/10 px-1.5 py-0.5 text-[10px] font-bold uppercase">
              {protocol}
            </span>
            <ArrowRight className="mt-0.5 size-3.5" />
          </div>
          <div className="min-w-0 rounded-lg border border-border/80 bg-muted/40 px-2.5 py-1">
            <div className="text-[10px] text-muted-foreground">承载隧道</div>
            <div className="truncate font-medium text-foreground">
              {selectedTunnel ? selectedTunnel.name : '未选择隧道'}
            </div>
          </div>
          <ArrowRight className="size-3.5 text-muted-foreground" />
          <div className="min-w-0 text-right">
            <div className="text-[10px] text-muted-foreground">出口目标</div>
            <Mono className="mt-0.5 block truncate font-semibold text-emerald-600 dark:text-emerald-400">
              {previewTargets[0] ?? '待填写目标'}
              {previewTargets.length > 1 ? ` +${previewTargets.length - 1}` : ''}
            </Mono>
          </div>
        </div>
      </SheetHeader>

      <div className="flex-1 space-y-4 overflow-y-auto px-6 py-5">
        <section className="space-y-4 rounded-xl border border-border/80 bg-card/60 p-4">
          <div className="flex items-center gap-3">
            <h3 className="text-sm font-semibold text-foreground">基本转发配置</h3>
            <Separator className="flex-1" />
          </div>
          <div className="grid gap-4 sm:grid-cols-2">
            <div className="space-y-1.5">
              <Label>所属直连隧道</Label>
              <Select
                value={tunnelId ? String(tunnelId) : undefined}
                onValueChange={(v) => {
                  setTunnelId(Number(v));
                  setPreferredExitClientIds([]);
                }}
              >
                <SelectTrigger className="w-full" aria-label="所属直连隧道">
                  <SelectValue placeholder="选择直连隧道…" />
                </SelectTrigger>
                <SelectContent>
                  {tunnels.map((t) => (
                    <SelectItem key={t.id} value={String(t.id)}>
                      {t.name}（{t.protocol.toUpperCase()}）
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>
            <div className="space-y-1.5">
              <Label htmlFor="df-name">规则名称</Label>
              <Input
                id="df-name"
                value={name}
                onChange={(e) => setName(e.target.value)}
                placeholder="例如 edge-https"
              />
            </div>
            <div className="space-y-1.5">
              <Label>监听协议</Label>
              <Select value={protocol} onValueChange={setProtocol}>
                <SelectTrigger className="w-full" aria-label="监听协议">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="tcp+udp">TCP + UDP</SelectItem>
                  <SelectItem value="tcp">仅 TCP</SelectItem>
                  <SelectItem value="udp">仅 UDP</SelectItem>
                </SelectContent>
              </Select>
            </div>
            <div className="space-y-1.5">
              <Label htmlFor="df-port">入口监听端口</Label>
              <Input
                id="df-port"
                type="number"
                min={0}
                max={65535}
                value={listenPort ? String(listenPort) : ''}
                onChange={(e) => {
                  const raw = e.target.value.trim();
                  const parsed = raw === '' ? 0 : Number(raw);
                  setListenPort(
                    Number.isNaN(parsed) ? 0 : Math.max(0, Math.min(65535, Math.trunc(parsed))),
                  );
                }}
                placeholder="留空自动分配"
              />
            </div>
          </div>

          {isMultiEntry && entryPortIntersection ? (
            entryPortIntersection.hasIntersection ? (
              <p className="text-xs text-muted-foreground">
                多入口自动分配交集端口范围：<Mono>{entryPortIntersection.formatted}</Mono>
                （所有入口将同时监听同一端口）。
              </p>
            ) : (
              <div className="flex items-start gap-2 rounded-lg border border-amber-500/40 bg-amber-500/10 px-3 py-2 text-xs text-amber-700 dark:text-amber-300">
                <AlertTriangle className="mt-0.5 size-3.5 shrink-0" />
                <span>
                  {entryPortIntersection.invalidIndex !== undefined
                    ? `入口节点 ${tunnelEntries[entryPortIntersection.invalidIndex]?.client_name ?? ''} 的端口范围格式无效，请检查节点配置。`
                    : '各入口节点的自动端口范围无交集（仅影响自动分配，请手工指定各入口均允许的端口，或调整节点端口范围）。'}
                </span>
              </div>
            )
          ) : null}

          <div className="space-y-1.5">
            <Label htmlFor="df-targets">出口目标地址（每行一个 host:port）</Label>
            <Textarea
              id="df-targets"
              rows={3}
              value={remoteText}
              onChange={(e) => setRemoteText(e.target.value)}
              placeholder={'198.51.100.10:443\n198.51.100.11:443'}
            />
          </div>

          {showPreferredExits ? (
            <div className="space-y-2.5 rounded-lg border border-border/70 bg-background/70 p-3">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <div>
                  <Label className="text-xs font-semibold text-foreground">
                    规则级出口优先级（可选）
                  </Label>
                  <p className="text-[11px] text-muted-foreground">
                    按顺序优先走指定出口，全部不可用时自动故障转移至其余健康出口；热更新仅影响新建连接。
                  </p>
                </div>
                {preferredExitClientIds.length > 0 ? (
                  <Button
                    type="button"
                    variant="ghost"
                    size="sm"
                    className="h-7 px-2 text-xs text-muted-foreground"
                    onClick={() => setPreferredExitClientIds([])}
                  >
                    恢复隧道默认策略
                  </Button>
                ) : null}
              </div>

              {preferredExitClientIds.length > 0 ? (
                <div className="space-y-1.5">
                  {preferredExitClientIds.map((cid, idx) => {
                    const node = tunnelExitByClientId.get(cid);
                    const label = node?.client_name ?? clientById.get(cid)?.name ?? cid;
                    const isStale = !node;
                    return (
                      <div
                        key={cid}
                        className="flex items-center justify-between gap-2 rounded-md border border-border/70 bg-muted/30 px-2.5 py-1.5 text-xs"
                      >
                        <div className="flex min-w-0 items-center gap-2">
                          <span className="rh-mono inline-flex size-5 shrink-0 items-center justify-center rounded bg-primary/10 text-[11px] font-semibold text-primary">
                            {idx + 1}
                          </span>
                          <span className="truncate font-medium text-foreground">{label}</span>
                          {isStale ? (
                            <span className="rounded bg-amber-500/15 px-1.5 py-0.5 text-[10px] text-amber-700 dark:text-amber-300">
                              已不在当前隧道出口中
                            </span>
                          ) : null}
                        </div>
                        <div className="flex shrink-0 items-center gap-1">
                          <Button
                            type="button"
                            variant="ghost"
                            size="icon"
                            className="size-6"
                            aria-label={`上移 ${label}`}
                            disabled={idx === 0}
                            onClick={() => movePreferredExit(idx, -1)}
                          >
                            <ArrowUp className="size-3.5" />
                          </Button>
                          <Button
                            type="button"
                            variant="ghost"
                            size="icon"
                            className="size-6"
                            aria-label={`下移 ${label}`}
                            disabled={idx === preferredExitClientIds.length - 1}
                            onClick={() => movePreferredExit(idx, 1)}
                          >
                            <ArrowDown className="size-3.5" />
                          </Button>
                          <Button
                            type="button"
                            variant="ghost"
                            size="icon"
                            className="size-6 text-muted-foreground hover:text-destructive"
                            aria-label={`移除 ${label}`}
                            onClick={() =>
                              setPreferredExitClientIds((prev) => prev.filter((x) => x !== cid))
                            }
                          >
                            <X className="size-3.5" />
                          </Button>
                        </div>
                      </div>
                    );
                  })}
                </div>
              ) : (
                <p className="text-xs text-muted-foreground">
                  当前跟随隧道默认选路策略（不限定特定出口）。
                </p>
              )}

              {tunnelExits.length >= 2 && availablePreferredExits.length > 0 ? (
                <Select
                  value=""
                  onValueChange={(cid) => {
                    if (!cid) return;
                    setPreferredExitClientIds((prev) =>
                      prev.includes(cid) ? prev : [...prev, cid],
                    );
                  }}
                >
                  <SelectTrigger className="w-full" aria-label="添加优先出口">
                    <SelectValue placeholder="添加优先出口节点…" />
                  </SelectTrigger>
                  <SelectContent>
                    {availablePreferredExits.map((ex) => (
                      <SelectItem key={ex.client_id} value={ex.client_id}>
                        {ex.client_name}（{ex.client_id}）
                      </SelectItem>
                    ))}
                  </SelectContent>
                </Select>
              ) : null}
            </div>
          ) : null}
        </section>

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
                <span>高级配置（监听 IP / 选路 / 限速 / PROXY protocol）</span>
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
              <Label htmlFor="df-ip">入口监听 IP</Label>
              <Input
                id="df-ip"
                value={listenIp}
                onChange={(e) => setListenIp(e.target.value)}
                placeholder="留空继承节点默认"
              />
              {specificListenIpOnMulti ? (
                <p className="text-[11px] text-amber-600 dark:text-amber-400">
                  多入口下指定单个网卡 IP 可能导致其他入口绑定失败，建议留空继承各节点默认监听 IP。
                </p>
              ) : null}
            </div>
            <div className="space-y-1.5">
              <Label>多目标选路</Label>
              <Select value={targetStrategy} onValueChange={setTargetStrategy}>
                <SelectTrigger className="w-full" aria-label="多目标选路">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="fifo">顺序主备</SelectItem>
                  <SelectItem value="round">轮询均衡</SelectItem>
                  <SelectItem value="rand">随机分配</SelectItem>
                </SelectContent>
              </Select>
            </div>
            <div className="space-y-1.5">
              <Label htmlFor="df-bw">
                规则带宽限速{isMultiEntry ? '（单入口独立生效）' : ''}
              </Label>
              <Input
                id="df-bw"
                value={bandwidthLimit}
                onChange={(e) => setBandwidthLimit(e.target.value)}
                placeholder="留空不限，如 10MB"
              />
            </div>
            <div className="space-y-1.5">
              <Label htmlFor="df-mc">
                最大并发连接数{isMultiEntry ? '（单入口独立生效）' : ''}
              </Label>
              <Input
                id="df-mc"
                type="number"
                min={0}
                value={maxConns ? String(maxConns) : ''}
                onChange={(e) => {
                  const raw = e.target.value.trim();
                  const parsed = raw === '' ? 0 : Number(raw);
                  setMaxConns(Number.isNaN(parsed) ? 0 : Math.max(0, parsed));
                }}
                placeholder="留空不限"
              />
            </div>
            <div className="space-y-1.5">
              <Label>入站 PROXY protocol</Label>
              <Select value={proxyProtoIn} onValueChange={setProxyProtoIn}>
                <SelectTrigger className="w-full" aria-label="入站 PROXY protocol">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="none">关闭</SelectItem>
                  <SelectItem value="v1">v1</SelectItem>
                  <SelectItem value="v2">v2</SelectItem>
                </SelectContent>
              </Select>
            </div>
            <div className="space-y-1.5">
              <Label>出站 PROXY protocol</Label>
              <Select value={proxyProtoOut} onValueChange={setProxyProtoOut}>
                <SelectTrigger className="w-full" aria-label="出站 PROXY protocol">
                  <SelectValue />
                </SelectTrigger>
                <SelectContent>
                  <SelectItem value="none">关闭</SelectItem>
                  <SelectItem value="v1">v1</SelectItem>
                  <SelectItem value="v2">v2</SelectItem>
                </SelectContent>
              </Select>
            </div>
            <div className="space-y-1.5 sm:col-span-2">
              <Label htmlFor="df-remark">备注</Label>
              <Input
                id="df-remark"
                value={remark}
                onChange={(e) => setRemark(e.target.value)}
                placeholder="可选说明"
              />
            </div>
          </CollapsibleContent>
        </Collapsible>
      </div>

      <SheetFooter className="flex-row items-center justify-end gap-2 border-t border-border/80 bg-card/90 px-6 py-4">
        <Button type="button" variant="outline" onClick={onClose}>
          取消
        </Button>
        <Button type="button" disabled={saveMut.isPending} onClick={submitForm}>
          {saveMut.isPending ? <Loader2 className="size-4 animate-spin" /> : null}
          {editing ? '保存变更' : '创建转发端口'}
        </Button>
      </SheetFooter>
    </>
  );
}
