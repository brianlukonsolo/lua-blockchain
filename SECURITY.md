# Security

## Reporting

This repository does not yet have a private coordinated disclosure channel.

Until one exists:

- do not post live secrets, private keys, or exploit details in public issues
- open a minimal issue that states a security concern exists
- rotate any exposed node credentials before sharing reproduction details

## Current Boundary

The repo now includes:

- TLS on the native TCP P2P transport
- signed node identities on P2P hello messages
- peer admission controls with optional peer ID allowlists
- per-IP and per-subnet peer caps
- rate limiting and admin/peer shared-secret controls on HTTP endpoints
- per-client rate limits behind a reverse proxy, trusting `X-Forwarded-For` only from `BLOCKCHAIN_TRUSTED_PROXIES`
- an optional HTTPS front end (`docker-compose.https.yml`, Caddy)
- all container processes running as an unprivileged user, with owner-only permissions on `/app/data`
- security headers on every HTTP response (Content-Security-Policy, frame, sniffing and referrer policies) and no server version banner
- backups that encrypt node private keys with `BLOCKCHAIN_BACKUP_ENCRYPTION_KEY`, or leave them out

The repo does not yet claim:

- an independent external security audit
- a hardened public-internet discovery transport
- battle-tested public-chain consensus behavior
- production wallet custody or HSM integration

## Deployment Guidance

- run with `BLOCKCHAIN_MODE=production`
- set strong values for `BLOCKCHAIN_ADMIN_TOKEN` and `BLOCKCHAIN_PEER_SHARED_SECRET`
- keep `BLOCKCHAIN_P2P_TLS_ENABLED=true`
- restrict or disable UDP gossip on public internet deployments
- back up `/app/data/` and protect it as node-critical state
- use `POST /api/admin/backup` with an admin token for consistent in-process snapshots
- set `BLOCKCHAIN_BACKUP_ENCRYPTION_KEY` so backups include the node keys encrypted, and keep that key off the node
- serve the HTTP API over HTTPS (for example with `docker-compose.https.yml`) and set `BLOCKCHAIN_TRUSTED_PROXIES` for any proxy in front of the node
