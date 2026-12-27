import { describe, expect, it } from 'vitest';

import { buildClientDockerCompose } from '@/features/clients/snippets';

describe('buildClientDockerCompose', () => {
  it('生成包含 network_mode: host 与环境变量的标准 docker-compose.yml（开启跳过 TLS 校验）', () => {
    const yaml = buildClientDockerCompose({
      serverAddr: 'relay.example.com:7100',
      protocol: 'tls',
      clientId: 'cli-1',
      secret: 'sec-abc',
      tlsInsecure: true,
    });
    expect(yaml).toContain('image: ghcr.io/xbclub/rabbithole-client:latest');
    expect(yaml).toContain('network_mode: host');
    expect(yaml).toContain('RH_SERVER: "relay.example.com:7100"');
    expect(yaml).toContain('RH_PROTOCOL: "tls"');
    expect(yaml).toContain('RH_CLIENT_ID: "cli-1"');
    expect(yaml).toContain('RH_SECRET: "sec-abc"');
    expect(yaml).toContain('RH_TLS_INSECURE: "true"');
  });

  it('关闭跳过 TLS 校验时不输出 RH_TLS_INSECURE，且正确转义 IPv6 地址', () => {
    const yaml = buildClientDockerCompose({
      serverAddr: '[2001:db8::1]:7100',
      protocol: 'quic',
      clientId: 'cli-2',
      secret: 'sec-xyz',
      tlsInsecure: false,
    });
    expect(yaml).toContain('RH_SERVER: "[2001:db8::1]:7100"');
    expect(yaml).not.toContain('RH_TLS_INSECURE');
  });
});
