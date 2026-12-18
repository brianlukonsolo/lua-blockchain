<p align="center">
  <img src="assets/logo.svg" alt="lua-blockchain logo" width="640">
</p>

<p align="center">🌐 <strong><a href="https://brianlukonsolo.github.io/lua-blockchain/">Explore the project page →</a></strong></p>

<p align="center">
  <img alt="OpenResty" src="https://img.shields.io/badge/OpenResty-1.31.9.1-15A9DF">
  <img alt="LuaJIT" src="https://img.shields.io/badge/Lua-LuaJIT%202.1-2C2D72?logo=lua&logoColor=white">
  <img alt="SQLite" src="https://img.shields.io/badge/storage-SQLite-003B57?logo=sqlite&logoColor=white">
  <img alt="Docker" src="https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white">
</p>

A **proof-of-work blockchain node** written in **Lua** 🌙⛓️

It runs on **OpenResty** (nginx + LuaJIT) inside **Docker**. You get signed transactions, account balances, mining, a peer-to-peer network and a web console in the browser.

The [GitHub Pages site](https://brianlukonsolo.github.io/lua-blockchain/) explains the architecture and includes a browser-only SHA-256 chain-link demonstration. It is a static project introduction; run Docker for the real node. Pages publishes the `docs/` folder from `main`, without a build step.

---

<!-- project-demo:start -->
## 🎬 30-second recorded demo


<!-- source-stats:start -->
📏 **10,459 source lines of code** · **Languages:** Lua, JavaScript, CSS, HTML, YAML, Shell, Dockerfile.

<details>
<summary>Exact source lines by language</summary>

| Language | Source lines |
| --- | ---: |
| Lua | 7,538 |
| JavaScript | 1,251 |
| CSS | 777 |
| HTML | 716 |
| YAML | 121 |
| Shell | 40 |
| Dockerfile | 16 |
| **Total** | **10,459** |

</details>

<sub>First-party source + tests; scc 4.1.0; excludes blank/comment, vendor, generated, docs and data Counted 18 Dec 2026.</sub>
<!-- source-stats:end -->

<p align="center"><img src="docs/site/demo.gif" width="840" alt="Lua blockchain — 30-second recorded demonstration"></p>

30-second browser SHA-256 demonstration: alter a block, inspect its broken link, rebuild links and reset. This is the simplified browser model, rather than mining or a Lua node.
<!-- project-demo:end -->

## ✨ Features

**⛓️ Chain**
- ⛏️ Proof-of-work mining. The difficulty retargets to aim for a set block time
- 🏆 Fork choice picks the chain with the **most cumulative work**
- ✅ Full validation of every block: links, hashes, proofs, difficulty and work

**💰 Wallets and transactions**
- 🔑 Wallets are generated **in your browser**, and transactions are signed there (ECDSA P-256). Private keys never reach the server
- 💸 Account balances, nonces, fees, mining rewards and a validated mempool

**🌐 Network**
- 🔒 Signed peer-to-peer transport over **TLS** (TCP) for handshakes, header sync, block push and transaction relay
- 📣 **UDP gossip** for fast peer discovery
- 🩺 Peer records with health, reputation, cooldown and ban state
- 🚪 Peer admission controls: peer ID allowlists plus per-IP and per-subnet limits
- 🆔 Networks are kept apart by `chain_id`

**🛡️ Operations**
- 💾 Transactional **SQLite** storage on a persistent Docker volume
- 🧯 Production guardrails: rate limits, admin and peer authentication, and readiness checks that refuse unsafe settings
- 🔐 Ready-made **HTTPS** front end (Caddy, automatic certificates), with rate limits applied to each real client
- 👤 Runs as an **unprivileged user**, with security headers (CSP and more) on every response
- 🗄️ One-call backups of the database and node keys, with **private keys encrypted**
- ⚡ Fast reads: signatures are checked in-process and cached, and public lists are paged
- 🖥️ A web console for wallets, mining, peers, the mempool and a block explorer

---

## 🚀 Quick start

You need **Docker** with the Compose plugin (Docker Desktop includes both).

```sh
git clone https://github.com/brianlukonsolo/lua-blockchain.git
cd lua-blockchain

./start.sh        # ▶️  build the image and start the node in the background
```

Then open the web console at **http://127.0.0.1:8080/** 🎉

> 💡 Port 8080 already in use? Start on another port: `BLOCKCHAIN_PORT=18080 ./start.sh`

| Script | What it does |
| --- | --- |
| `./start.sh` | ▶️ Build the image and start the node in the background |
| `./stop.sh` | ⏹️ Stop the node (your chain data is kept) |
| `./test.sh` | 🧪 Run the test suites inside the container |
| `./connect.sh` | 🐚 Open a shell inside the running container |
| `./docker-build.sh` | 🔨 Build the image only |

### 🔌 Try the API

```sh
curl http://127.0.0.1:8080/api/health              # is the node up?
curl http://127.0.0.1:8080/api/info                # node settings and a summary of the chain
curl http://127.0.0.1:8080/api/chain               # the whole chain
curl http://127.0.0.1:8080/api/validate            # {"reason":"Chain is valid","valid":true}
curl http://127.0.0.1:8080/api/hash/sha256/hello   # SHA-256 of any string
```

To mine, create a wallet in the web console and use its `lbc_…` address:

```sh
curl -X POST http://127.0.0.1:8080/api/mine \
     -H "Content-Type: application/json" \
     -d '{"miner": "lbc_your_wallet_address"}'
```

> 🔐 When `BLOCKCHAIN_ADMIN_TOKEN` is set, admin routes such as mining also need the header `X-Blockchain-Admin-Token: <token>` (or `Authorization: Bearer <token>`).

---

## 🏗️ How it works

One container runs three processes. `entrypoint.sh` starts them as the unprivileged `blockchain` user:

```mermaid
flowchart LR
    user["🖥️ Browser / curl"] -- "HTTP :8080" --> nginx["⚙️ OpenResty<br/>app.lua"]
    peersTcp["🌐 Remote peers"] <-- "TLS :19100" --> p2p["🔒 p2p_daemon.lua"]
    peersUdp["🌐 Remote peers"] <-- "UDP :19090" --> gossip["📣 gossip_daemon.lua"]
    p2p -- "loopback HTTP" --> nginx
    gossip -- "loopback HTTP" --> nginx
    nginx --> db[("💾 SQLite<br/>/app/data/blockchain.db")]
```

1. ⚙️ **OpenResty** serves the HTTP API and the web console on port `8080`. `app.lua` handles every request. Workers share one SQLite database, and a lock makes changes to the chain happen one at a time. `init_worker.lua` runs the background peer maintenance.
2. 🔒 **P2P daemon** (`p2p_daemon.lua`, port `19100/tcp`) talks to other nodes over TLS with signed messages. It handles handshakes, header sync (`get_headers`), block push (`block`) and transaction relay.
3. 📣 **Gossip daemon** (`gossip_daemon.lua`, port `19090/udp`) sends and receives UDP announcements so nodes find each other quickly.

The two daemons never touch the database themselves. They pass everything to OpenResty over loopback HTTP (`/api/network/p2p/*` and `/api/network/gossip/announce`), so every change goes through the same code and the same lock. Turn them on or off with `BLOCKCHAIN_P2P_ENABLED` and `BLOCKCHAIN_GOSSIP_ENABLED`.

| Port | Process | Purpose | Change it with |
| --- | --- | --- | --- |
| `8080/tcp` | OpenResty | HTTP API and web console | `BLOCKCHAIN_PORT` (host side) |
| `19100/tcp` | P2P daemon | Signed peer transport over TLS | `BLOCKCHAIN_P2P_PORT` |
| `19090/udp` | Gossip daemon | Peer discovery announcements | `BLOCKCHAIN_GOSSIP_PORT` |

### 🧰 Built with

- **OpenResty / LuaJIT** for the web server and the daemons
- **SQLite** (`lua-sql-sqlite3`) for transactional chain storage
- **OpenSSL** through `lua-luaossl`: SHA-256, wallet keys, signatures and backup encryption, all in-process (the `openssl` command only makes the P2P TLS certificate)
- **LuaSocket + LuaSec** for peer transport, loopback calls and UDP gossip
- **Docker Compose** to run it all

---

## 📁 Project layout

```text
lua-blockchain/
├── app/                      🟦 everything that runs inside the container (copied to /app)
│   ├── app.lua               HTTP routing, policy checks and API handlers
│   ├── init_worker.lua       background peer maintenance
│   ├── p2p_daemon.lua        TLS peer transport daemon
│   ├── gossip_daemon.lua     UDP gossip daemon
│   ├── entrypoint.sh         drops to the unprivileged user, starts the daemons, then OpenResty
│   ├── nginx.conf            OpenResty settings and routes
│   ├── mime.types            content types for the web console
│   ├── classes/
│   │   ├── blockchain.lua    blocks, transactions, mining, fork choice, validation
│   │   ├── config.lua        settings from environment variables, production guardrails
│   │   ├── crypto.lua        wallet keys, signatures and backup encryption (OpenSSL)
│   │   ├── client_ip.lua     real client address behind a trusted reverse proxy
│   │   ├── hashing.lua       SHA-256 and base64
│   │   ├── network.lua       peer records, admission, health and reputation
│   │   ├── state_store.lua   SQLite tables and queries
│   │   ├── storage.lua       safe file writes
│   │   ├── node_identity.lua signed node identity
│   │   ├── tls_identity.lua  P2P TLS certificate
│   │   ├── canonical_json.lua, json.lua, requests.lua   encoding and HTTP helpers
│   └── static/               🖥️ web console (index.html, app.js, styles.css, favicon.svg)
├── tests/                    🧪 test suites and the Postman collection (copied to /tests)
├── deploy/https/Caddyfile     🔐 HTTPS reverse proxy settings (used by docker-compose.https.yml)
├── docs/                     🔐 threat model and security review checklist
├── assets/                   🎨 logo
├── Dockerfile
├── docker-compose.yml
├── docker-compose.https.yml  🔐 adds Caddy in front of the node for HTTPS
├── .env.example              ⚙️ example production settings
└── start.sh · stop.sh · test.sh · connect.sh · docker-build.sh
```

---

## ⚙️ Configuration

Everything is set with `BLOCKCHAIN_*` environment variables. `docker-compose.yml` has safe development defaults, so `./start.sh` works with no setup.

For production, copy `.env.example` to `.env`, replace the secrets and public URLs, and set `BLOCKCHAIN_MODE=production`.

### 🚦 Production guardrails

In production mode, `/api/ready` reports **not ready** until all of these are fixed:

- 🔑 `BLOCKCHAIN_ADMIN_TOKEN` is missing or shorter than 32 characters
- 🤝 `BLOCKCHAIN_PEER_SHARED_SECRET` is missing or shorter than 32 characters
- 🌍 `BLOCKCHAIN_NODE_URL` is missing or not `https`
- 🔒 `BLOCKCHAIN_REQUIRE_HTTPS_PEERS` is not `true`
- 📋 neither `BLOCKCHAIN_ALLOWED_PEER_IDS` nor `BLOCKCHAIN_ALLOWED_PEER_HOSTS` is set
- 📞 `BLOCKCHAIN_P2P_DIAL_DISCOVERED_PEERS=true` is set without `BLOCKCHAIN_ALLOWED_PEER_IDS`
- 🔗 `BLOCKCHAIN_BOOTSTRAP_PEERS` contains a URL that is not `https`
- 🔓 native P2P TLS is turned off
- 📣 UDP gossip is on without `BLOCKCHAIN_ALLOW_PLAINTEXT_GOSSIP=true`
- 👛 server-side wallet creation is on

In production, unexpected server errors return a plain `Internal server error` to the client. The full stack trace goes only to the server log.

### 🔐 HTTPS

`docker-compose.https.yml` puts [Caddy](https://caddyserver.com/) in front of the node. Caddy gets and renews a certificate by itself, so you only need a domain name:

```sh
BLOCKCHAIN_DOMAIN=node-1.example.com \
  docker compose -f docker-compose.yml -f docker-compose.https.yml up -d --build
```

- 🌍 Point the domain's DNS at the machine and open ports `80` and `443`. Set `BLOCKCHAIN_NODE_URL=https://node-1.example.com` too.
- 🚪 Port `8080` is no longer published, so the API is only reachable through Caddy. The P2P and gossip ports are still published directly.
- 🧑‍🤝‍🧑 Rate limits count each real client. Caddy passes the client address in `X-Forwarded-For`, and the node believes that header **only** from Caddy's fixed address. A client cannot dodge its limit by sending a fake header.
- 🧭 Caddy sits at `172.30.250.10` on its own network. If that subnet clashes with yours, set `BLOCKCHAIN_PROXY_SUBNET` and `BLOCKCHAIN_PROXY_IP`.

Using your own proxy or load balancer instead? Set `BLOCKCHAIN_TRUSTED_PROXIES` to its address or range (for example `10.0.0.0/8`). Without it, `X-Forwarded-For` is ignored and every request counts against the address that connected.

### 🗄️ Backups

`POST /api/admin/backup` writes a consistent copy of the database, the public keys and the TLS certificate to `BLOCKCHAIN_BACKUP_DIR`, plus a JSON manifest.

- 🔑 Set `BLOCKCHAIN_BACKUP_ENCRYPTION_KEY` (at least 32 characters) to include the node's private keys. They are written **encrypted** (AES-256 with a PBKDF2 key) as `*.pem.enc` files.
- 🚫 Without that key, the private keys are left out, and the manifest says so. A backup never holds a plain-text private key.
- 🧳 Keep the encryption key somewhere other than the node, and copy backups off the machine.

To get a private key back, run this with the same key in `BLOCKCHAIN_BACKUP_ENCRYPTION_KEY` (the manifest has the command too):

```sh
openssl enc -d -aes-256-cbc -pbkdf2 -iter 600000 -md sha256 \
  -in FILE.enc -out FILE -pass env:BLOCKCHAIN_BACKUP_ENCRYPTION_KEY
```

To restore a node, stop it, then put the backup's `.db` file at `BLOCKCHAIN_DATA_FILE` and the decrypted keys at their `*_KEY_PATH` locations in the `blockchain_data` volume.

<details>
<summary>📋 <b>All settings</b> (values are the examples from <code>.env.example</code>)</summary>

**🆔 Node**

| Variable | Example |
| --- | --- |
| `BLOCKCHAIN_MODE` | `production` (default `development`) |
| `BLOCKCHAIN_PORT` | `8080` |
| `BLOCKCHAIN_NODE_ID` | `node-1` |
| `BLOCKCHAIN_NODE_URL` | `https://node-1.example.com` |
| `BLOCKCHAIN_CHAIN_ID` | `lua-blockchain-mainnet` |
| `BLOCKCHAIN_DATA_FILE` | `/app/data/blockchain.db` |
| `BLOCKCHAIN_BACKUP_DIR` | `/app/data/backups` |
| `BLOCKCHAIN_NODE_IDENTITY_PRIVATE_KEY_PATH` | `/app/data/node_identity_private.pem` |
| `BLOCKCHAIN_NODE_IDENTITY_PUBLIC_KEY_PATH` | `/app/data/node_identity_public.pem` |

**⛏️ Mining and difficulty**

| Variable | Example |
| --- | --- |
| `BLOCKCHAIN_DIFFICULTY` | `0000` |
| `BLOCKCHAIN_TARGET_BLOCK_SECONDS` | `30` |
| `BLOCKCHAIN_DIFFICULTY_ADJUSTMENT_WINDOW` | `10` |
| `BLOCKCHAIN_MIN_DIFFICULTY_PREFIX_LENGTH` | `2` |
| `BLOCKCHAIN_MAX_DIFFICULTY_PREFIX_LENGTH` | `6` |
| `BLOCKCHAIN_REWARD` | `1` |

**💸 Transactions**

| Variable | Example |
| --- | --- |
| `BLOCKCHAIN_MAX_PENDING_TRANSACTIONS` | `5000` |
| `BLOCKCHAIN_MAX_TRANSACTIONS_PER_BLOCK` | `250` |
| `BLOCKCHAIN_MIN_TRANSACTION_FEE` | `0.01` |
| `BLOCKCHAIN_MAX_TRANSACTION_NOTE_BYTES` | `280` |
| `BLOCKCHAIN_ENABLE_SERVER_WALLETS` | `false` |

**🔐 Security and rate limits**

| Variable | Example |
| --- | --- |
| `BLOCKCHAIN_ADMIN_TOKEN` | a long random secret |
| `BLOCKCHAIN_PEER_SHARED_SECRET` | a long random secret shared by your peers |
| `BLOCKCHAIN_PUBLIC_RATE_LIMIT_PER_MINUTE` | `240` |
| `BLOCKCHAIN_ADMIN_RATE_LIMIT_PER_MINUTE` | `60` |
| `BLOCKCHAIN_PEER_RATE_LIMIT_PER_MINUTE` | `600` |
| `BLOCKCHAIN_TRUSTED_PROXIES` | addresses or CIDR ranges of your reverse proxies, for example `172.30.250.10` (empty: trust none) |
| `BLOCKCHAIN_BACKUP_ENCRYPTION_KEY` | a long random secret, 32 characters or more (empty: backups leave private keys out) |

**🤝 Peers**

| Variable | Example |
| --- | --- |
| `BLOCKCHAIN_PEER_TIMEOUT_SECONDS` | `5` |
| `BLOCKCHAIN_MAX_PEERS` | `64` |
| `BLOCKCHAIN_REQUIRE_HTTPS_PEERS` | `true` |
| `BLOCKCHAIN_ALLOWED_PEER_HOSTS` | `node-1.example.com,node-2.example.com,node-3.example.com` |
| `BLOCKCHAIN_ALLOWED_PEER_IDS` | `peer-id-node-1,peer-id-node-2,peer-id-node-3` |
| `BLOCKCHAIN_BOOTSTRAP_PEERS` | `https://node-2.example.com,https://node-3.example.com` |
| `BLOCKCHAIN_PEER_DISCOVERY_FANOUT` | `8` |
| `BLOCKCHAIN_PEER_ADVERTISED_LIMIT` | `16` |
| `BLOCKCHAIN_PEER_BACKOFF_BASE_SECONDS` | `15` |
| `BLOCKCHAIN_PEER_BAN_SECONDS` | `300` |
| `BLOCKCHAIN_PEER_MAX_FAILURES_BEFORE_BAN` | `5` |
| `BLOCKCHAIN_MAX_PEERS_PER_IP` | `4` |
| `BLOCKCHAIN_MAX_PEERS_PER_SUBNET` | `8` |
| `BLOCKCHAIN_PEER_MAINTENANCE_ENABLED` | `true` |
| `BLOCKCHAIN_PEER_MAINTENANCE_INTERVAL_SECONDS` | `30` |

**🔒 P2P transport (TCP + TLS)**

| Variable | Example |
| --- | --- |
| `BLOCKCHAIN_P2P_ENABLED` | `true` |
| `BLOCKCHAIN_P2P_BIND_HOST` | `0.0.0.0` |
| `BLOCKCHAIN_P2P_PORT` | `19100` |
| `BLOCKCHAIN_P2P_ADVERTISE_HOST` | `node-1.example.com` |
| `BLOCKCHAIN_P2P_SEEDS` | `node-2.example.com:19100,node-3.example.com:19100` |
| `BLOCKCHAIN_P2P_DIAL_DISCOVERED_PEERS` | `false` |
| `BLOCKCHAIN_P2P_CONNECT_INTERVAL_SECONDS` | `5` |
| `BLOCKCHAIN_P2P_POLL_INTERVAL_SECONDS` | `2` |
| `BLOCKCHAIN_P2P_MAX_MESSAGE_BYTES` | `1048576` |
| `BLOCKCHAIN_P2P_TLS_ENABLED` | `true` |
| `BLOCKCHAIN_P2P_TLS_CERT_PATH` | `/app/data/node_p2p_cert.pem` |
| `BLOCKCHAIN_P2P_TLS_KEY_PATH` | `/app/data/node_p2p_key.pem` |

**📣 UDP gossip**

| Variable | Example |
| --- | --- |
| `BLOCKCHAIN_GOSSIP_ENABLED` | `false` |
| `BLOCKCHAIN_ALLOW_PLAINTEXT_GOSSIP` | `false` |
| `BLOCKCHAIN_GOSSIP_BIND_HOST` | `0.0.0.0` |
| `BLOCKCHAIN_GOSSIP_PORT` | `19090` |
| `BLOCKCHAIN_GOSSIP_ADVERTISE_HOST` | `node-1.example.com` |
| `BLOCKCHAIN_GOSSIP_SEEDS` | `node-2.example.com:19090,node-3.example.com:19090` |
| `BLOCKCHAIN_GOSSIP_FANOUT` | `3` |
| `BLOCKCHAIN_GOSSIP_INTERVAL_SECONDS` | `5` |
| `BLOCKCHAIN_GOSSIP_MESSAGE_TTL_SECONDS` | `30` |
| `BLOCKCHAIN_GOSSIP_MAX_HOPS` | `3` |

</details>

💾 Chain data lives in the `blockchain_data` Docker volume, mounted at `/app/data`. `./stop.sh` keeps it. Run `docker compose down -v` to wipe it and start a fresh chain.

---

## 📡 API

**Who can call it:** 🌍 anyone (rate limited) · 🔑 admin token, when one is set · 🤝 peer shared secret, when one is set

Paged lists answer with `count`, `total`, `limit` and `offset` (blocks with `from_height`, `next_from_height` and `previous_from_height`), so a client can walk through them page by page.

**🩺 Node**

| Method | Route | Access | Description |
| --- | --- | --- | --- |
| `GET` | `/api/health` | 🌍 | Liveness check |
| `GET` | `/api/ready` | 🌍 | Readiness, including the production guardrails |
| `GET` | `/api/info` | 🌍 | Node settings, capabilities and a summary: the latest 25 blocks, top 25 accounts and first 25 pending transactions (`?from_height=&limit=` picks the blocks) |
| `GET` | `/api/stats` | 🌍 | Chain statistics |
| `GET` | `/api/hash/sha256/{string}` | 🌍 | SHA-256 of a string |

**⛓️ Chain and blocks**

| Method | Route | Access | Description |
| --- | --- | --- | --- |
| `GET` | `/api/chain` | 🌍 | Blocks by height, the newest 25 by default (`?from_height=1&limit=200`, at most 200) |
| `GET` | `/api/blocks/{index}` | 🌍 | One block by height |
| `GET` | `/api/blocks/hash/{hash}` | 🌍 | One block by hash |
| `GET` | `/api/headers` | 🌍 | Block headers (`?from_height=1&limit=32`) |
| `GET` | `/api/locator` | 🌍 | Block locator for syncing |
| `GET` | `/api/validate` | 🌍 | Validate the whole chain |
| `POST` | `/api/mine` | 🔑 | Mine a block, with the reward going to `{"miner": "lbc_…"}` |

**💰 Accounts and transactions**

| Method | Route | Access | Description |
| --- | --- | --- | --- |
| `GET` | `/api/accounts` | 🌍 | Account balances, largest first (`?offset=0&limit=100`, at most 500) |
| `GET` | `/api/accounts/{address}` | 🌍 | One account's balance and next nonce |
| `GET` | `/api/transactions/pending` | 🌍 | The mempool (`?offset=0&limit=100`; also `/api/mempool`) |
| `POST` | `/api/transactions` | 🌍 | Submit a signed transfer |
| `POST` | `/api/wallets` | 🔑 | Create a wallet on the server (off by default) |

**🤝 Peers and consensus**

| Method | Route | Access | Description |
| --- | --- | --- | --- |
| `GET` | `/api/peers` | 🌍 | Known peers with their health |
| `POST` | `/api/peers` | 🔑 | Register a peer |
| `POST` | `/api/consensus/resolve` | 🔑 | Sync with peers and adopt the chain with the most work |
| `POST` | `/api/admin/backup` | 🔑 | Back up the database and node keys to `BLOCKCHAIN_BACKUP_DIR` (see 🗄️ Backups under Configuration) |

**🔁 Node-to-node** (used by peers and the local daemons)

| Method | Route | Access | Description |
| --- | --- | --- | --- |
| `GET` | `/api/network/peers` | 🤝 | Peer directory exchange |
| `POST` | `/api/network/transactions` | 🤝 | Relay a transaction |
| `POST` | `/api/network/inventory` | 🤝 | Announce new blocks and peers |
| `POST` | `/api/network/blocks` | 🤝 | Push blocks |
| `POST` | `/api/network/p2p/peer-update` | 🤝 | P2P daemon reports a peer it connected to |
| `POST` | `/api/network/p2p/peer-failure` | 🤝 | P2P daemon reports a failed peer |
| `POST` | `/api/network/gossip/announce` | 🤝 | Gossip daemon passes on an announcement |

🕰️ Older routes still work: `/get_chain`, `/mine_block?miner=…`, `/validate_chain` and `/hashing/sha256/{string}`.

<details>
<summary>🔎 <b>More on how the network behaves</b></summary>

- Peers identify themselves with **signed node identities** and advertise their TLS fingerprints in the signed hello message.
- Peers fetch missing headers with `get_headers`, push missing blocks with `block`, and relay signed transactions over the native TCP sessions.
- Peers also exchange directories over `GET /api/network/peers`, track health and cooldowns, and start from `BLOCKCHAIN_BOOTSTRAP_PEERS`, `BLOCKCHAIN_P2P_SEEDS` and `BLOCKCHAIN_GOSSIP_SEEDS`.
- When a node advertises the peers it knows, it removes their IP and subnet details first.

</details>

---

## 🧱 Data model

| 🧱 Each block stores | 💸 Each signed transfer stores |
| --- | --- |
| `index`, `timestamp`, `transactions` | `sender`, `recipient`, `amount`, `fee` |
| `proof`, `difficulty_prefix`, `hash_format` | `nonce`, `timestamp`, `note` |
| `work`, `cumulative_work` | `public_key`, `signature` |
| `previous_hash`, `hash`, `mined_by` | |

SQLite tables: `metadata`, `blocks`, `transactions`, `block_transactions`, `pending_transactions` and `peers`. Each peer row holds its discovery source, success and failure counts, cooldowns, last error and capabilities.

---

## 🖥️ Web console

Open **http://127.0.0.1:8080/** to:

- 👛 create, import and export wallets, all inside your browser
- ✍️ sign and send transactions locally
- 💰 see balances and nonces
- ⛏️ mine blocks
- 🤝 add peers, check their health and sync with them
- 🔍 browse the mempool, an account leaderboard and a block explorer

The console's Content-Security-Policy only lets scripts come from the node itself. Its fonts come from Google Fonts.

---

## 🧪 Tests

```sh
./test.sh
```

This runs six test suites inside the container with `luajit`:

| Test | Covers |
| --- | --- |
| `tests/hashing_spec.lua` | SHA-256 and base64 against the official test vectors |
| `tests/crypto_spec.lua` | Wallet keys and signatures, including keys and signatures made by the `openssl` command and browser-style raw signatures |
| `tests/client_ip_spec.lua` | Address parsing, trusted proxy ranges and spoofed `X-Forwarded-For` headers |
| `tests/backup_spec.lua` | Backups: private keys encrypted or left out, and decryptable with the `openssl` command |
| `tests/blockchain_spec.lua` | Blocks, transactions, mining, fork choice and validation |
| `tests/config_spec.lua` | Loading settings and the production guardrails |

📮 A Postman collection for the API is in `tests/postman/`.

---

## 🔐 Security

- 📄 `SECURITY.md` explains how to report a problem and what is in scope.
- 🗺️ `docs/threat-model.md` lists the assets, trust boundaries and mitigations.
- ✅ `docs/security-review-checklist.md` lists the review work still needed before calling this ready for a public network.
- 👤 Every process in the container runs as the unprivileged `blockchain` user, and the data volume is readable by that user only.
- 🧱 Responses carry a Content-Security-Policy, `X-Frame-Options: DENY`, `X-Content-Type-Options: nosniff` and `Referrer-Policy: no-referrer`, and do not advertise the server version.
- 🗄️ Backups encrypt private keys (see 🗄️ Backups under Configuration), but copying them off the machine and deciding how long to keep them is up to you.

---

## 🚧 Scope and limits

This node is much more hardened than the original demo, but it has clear limits:

- 🧩 Peer admission (ID allowlists, per-IP and per-subnet caps) makes eclipse and Sybil attacks harder, but it does not prevent them.
- 🐢 Peer discovery beyond the configured seeds is cautious by default, because the daemons are single-process and not a full async mesh network.
- 🏆 Fork choice uses the most cumulative work, but it is not a battle-tested public-chain implementation.
- 💾 Storage is transactional SQLite, not RocksDB/LevelDB-class node storage.
- 📣 UDP gossip is **plaintext**. On the public internet, restrict it or leave it off until an authenticated, encrypted discovery layer exists.
- ⏳ Some peer HTTP calls made from the API (for example consensus sync) use blocking LuaSocket inside nginx workers, so a slow peer can hold up a worker until the timeout.
- 🚫 There is no smart-contract VM, no validator set management and no independent security review yet.

> Treat it as a hardened learning node with documented review work left to do, **not** a Bitcoin or Ethereum replacement. 🙂
