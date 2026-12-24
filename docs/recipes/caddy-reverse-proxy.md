---
title: Behind a reverse proxy (Caddy, nginx, Traefik)
sidebar_label: Reverse proxy
description: Put Caddy, nginx or Traefik in front of `gmountie serve`, for a Let's Encrypt certificate or to share port 443.
---

# Behind a reverse proxy

**End state:** clients connect to `gmountie.example.com:443` and see a certificate from Let's Encrypt.

You don't need a proxy for encryption: the server speaks TLS on its own, and clients remember its certificate on the first connection. A proxy helps when you want a certificate that clients trust without that step, or when port 443 is shared with other services.

## What you need

- A running server ([systemd](./systemd.md) or [Docker](./docker.md)). If the proxy is on the same machine, make sure that nobody can go around it:
  - With systemd, set `server.address: 127.0.0.1`.
  - With Docker, keep `server.address: 0.0.0.0`, because the container has a loopback address of its own, and publish the port on this machine only: `-p 127.0.0.1:9449:9449`. The compose file does that by default.
- A DNS name that points to the machine, and ports `80` and `443` open.

In the examples the proxy speaks TLS to the server as well, and accepts the server's own certificate without checking it. That is fine on one machine or a network you trust. All three were tested with large uploads and idle mounts.

## Caddy

Caddy gets and renews the certificate by itself.

```caddyfile title="/etc/caddy/Caddyfile"
gmountie.example.com {
    reverse_proxy https://127.0.0.1:9449 {
        transport http {
            versions 2
            tls_insecure_skip_verify
        }
    }
}
```

```bash
sudo caddy validate --config /etc/caddy/Caddyfile
sudo systemctl reload caddy
```

## nginx

The certificate comes from `certbot` or a similar tool. `http2 on;` needs nginx 1.25.1; before that, write `listen 443 ssl http2;`.

```nginx
# Keeps connections to the server open. Without it nginx makes a new one for
# every request, which is several times slower.
upstream gmountie {
    server 127.0.0.1:9449;
    keepalive 16;
}

server {
    listen 443 ssl;
    http2 on;
    server_name gmountie.example.com;

    ssl_certificate     /etc/letsencrypt/live/gmountie.example.com/fullchain.pem;
    ssl_certificate_key /etc/letsencrypt/live/gmountie.example.com/privkey.pem;

    # Without this, writing a file larger than 1 MiB fails.
    client_max_body_size 0;
    client_body_timeout  1h;

    location / {
        grpc_pass grpcs://gmountie;
        grpc_read_timeout 1h;
        grpc_send_timeout 1h;
    }
}
```

## Traefik

For the file provider, with a `websecure` entry point on `:443` and a certificate resolver named `letsencrypt`:

```yaml title="dynamic.yml"
http:
  routers:
    gmountie:
      rule: Host(`gmountie.example.com`)
      entryPoints: [websecure]
      service: gmountie
      tls:
        certResolver: letsencrypt
  services:
    gmountie:
      loadBalancer:
        serversTransport: gmountie
        servers:
          - url: https://127.0.0.1:9449
  serversTransports:
    gmountie:
      insecureSkipVerify: true
```

## Connect

```bash
mkdir -p ~/shared
gmountie mount admin@gmountie.example.com:443/shared ~/shared
```

:::note
A proxy sees the traffic decrypted, including the login. Client certificates (`auth.type: mtls`) don't work through these setups, because the proxy ends the client's TLS connection.
:::

## Without TLS to the server

On the same machine you can also switch the server's TLS off. The server only allows this on a loopback address, so it does not work for a server in a Docker container of its own:

```yaml
server:
  address: 127.0.0.1
  port: 9449
  tls:
    disabled: true
```

Then use `reverse_proxy h2c://127.0.0.1:9449` in Caddy, `grpc_pass grpc://gmountie;` in nginx, or `url: h2c://127.0.0.1:9449` in Traefik.

## See also

- [Server configuration](../server/config.md) for `server.address` and `server.tls`
- [Troubleshooting](../troubleshooting.mdx)
