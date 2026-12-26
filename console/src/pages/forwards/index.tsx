import DirectTunnelsPage from '@/pages/tunnels';

/** 兼容旧路径 `/rabbithole/forwards`（含 `?tunnel=<id>` 筛选参数），直接进入一体化视图的「全部转发端口」标签。 */
export default function DirectForwardsPage() {
  return <DirectTunnelsPage initialTab="forwards" />;
}
