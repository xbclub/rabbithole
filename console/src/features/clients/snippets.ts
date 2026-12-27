/** 生成客户端 `docker-compose.yml` 配置片段（YAML 双引号转义，避免冒号/IPv6 解析歧义）。 */
export function buildClientDockerCompose({
  serverAddr,
  protocol,
  clientId,
  secret,
  tlsInsecure,
}: {
  serverAddr: string;
  protocol: string;
  clientId: string;
  secret: string;
  tlsInsecure: boolean;
}): string {
  const envLines = [
    `      RH_SERVER: ${JSON.stringify(serverAddr)}`,
    `      RH_PROTOCOL: ${JSON.stringify(protocol)}`,
    `      RH_CLIENT_ID: ${JSON.stringify(clientId)}`,
    `      RH_SECRET: ${JSON.stringify(secret)}`,
    ...(tlsInsecure ? ['      RH_TLS_INSECURE: "true"'] : []),
  ];
  return [
    'services:',
    '  rh-client:',
    '    image: ghcr.io/xbclub/rabbithole-client:latest',
    '    container_name: rh-client',
    '    restart: unless-stopped',
    '    network_mode: host',
    '    environment:',
    ...envLines,
  ].join('\n');
}
