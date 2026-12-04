# Changelog

## 1.1.1 — 2026-12-05

- Initialize Register, Gateway and Business runtime callbacks when each server object is constructed, in line with Localzet Server 7's `Server::runAll()` lifecycle.
- Configure Business client delivery over its persistent Gateway connections, including the shared secret and registration address.
- Preserve Gateway application callbacks while configuring its internal Server 7 lifecycle handlers.
- Verify delivery through `Triangle\MultiConnect\ClusterConnectionManager` using real Register, Gateway and Business processes and a loopback WebSocket client.

## 1.1.0

- Adapt the Federation protocol to Localzet Server 7.
