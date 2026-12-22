# stayConnect

stayConnect is an Android app and a Rust Linux server for collecting, encrypting, verifying, and sharing Wi-Fi network information.

The project combines:

- Kotlin and Jetpack Compose for the Android client
- a shared Rust core for ledger rules and binary formats
- P2P synchronization over Yggdrasil
- an optional Raft quorum for server-side ledger records
- local Wi-Fi, photo, QR, CSV, and OpenStreetMap workflows

## Main features

- Add networks manually or through QR codes, router photos, the image gallery, shared images, or CSV import
- Recognize router stickers locally with ML Kit and QR decoding
- Optionally use OpenRouter or an OpenAI-compatible local vision API for photo analysis
- Store network records in an Android Room database
- Encrypt record payloads and wrap data keys for selected contacts
- Search nearby Wi-Fi networks and verify passwords through Android Wi-Fi APIs
- Plot network coverage and locations on an OpenStreetMap map
- Import and export Wi-Fi information through the P2P object store
- Run a Yggdrasil storage node and optional OCR service on a phone or Linux server
- Reuse one notarized ledger implementation in Android and Rust server binaries

## Architecture

```text
Android app (Kotlin/Compose)
  ├── Room storage and UI
  ├── Ed25519/X25519 and AES-GCM implementation
  ├── P2P synchronization and Yggdrasil node
  └── Rust sccore library through JNI

Rust core (core/)
  ├── Binary protocol and notary engine
  ├── Ledger replay and transaction validation
  ├── Election implementation
  └── JNI exports for Android

Linux binaries
  ├── scserver: P2P server and quorum ledger
  ├── sctracker: Yggdrasil-NG peer discovery tracker
  └── tcp_node: bundled Yggdrasil overlay node

Auxiliary
  ├── rainbow/: rainbow-table CLI and storage format
  └── docs/: protocol and Linux server documentation
```

## Android app

### Record input

Records can be created in several ways:

- Manual entry with SSID, BSSID, security type, coordinates, and password
- Wi-Fi QR codes from the camera or a shared screenshot
- Router sticker photos and gallery images
- Images or text shared by another Android app
- CSV import with `MAC, SSID, password` or named columns

CSV reading detects comma, semicolon, or tab separators and supports UTF-8 and Windows-1251 encodings.

### Encryption and sharing

- Owners use Ed25519 keys for signatures and X25519 keys for key exchange.
- Android private keys are stored through Android Keystore.
- Record payloads are encrypted with AES-256-GCM.
- Access keys can be wrapped for a contact with X25519 and HKDF.
- Revoking access removes the wrapped key; recipients can no longer read a new copy of the record.

### P2P storage

The Android app can run a Yggdrasil node through `tcp_node`, packaged as
`libyggnode.so` because Android launches it from `nativeLibraryDir`. Storage blocks
are addressed by SHA-256 CID and copied between peers. Blocks and node announcements
are verified before use.
Signed blocks are retained even while the ledger is unavailable; records stay pending and out of the verified catalog
until membership can be checked. The phone's 5 GB block cache evicts oldest public records first, preserving
locally published and acquired records.

Remote P2P, notary, and participant synchronization connections use TCP through the
local `tcp_node` connect API and Yggdrasil IPv6 endpoints. Direct LAN and public-IP
P2P endpoints are rejected; only the app's own loopback services may use a local
connection. The Yggdrasil overlay port is forwarded by `tcp_node`, so router port
forwarding is not required.

The Android app supports a long-lived foreground storage node, but the node mode is optional.

### Nearby networks and coverage

The app scans Wi-Fi when granted location and nearby-device permissions. It can match a visible BSSID to a known record and use Android's Wi-Fi connection flow to test or apply a password.

Signal measurements are stored by location cell and can be used to show approximate coverage zones. Record names and passwords are not part of the coverage map.

### Languages

English and Russian UI resources are included:

- `app/src/main/res/values/strings_ui.xml`
- `app/src/main/res/values-ru/strings_ui.xml`

## Rust core

The `core/` crate contains the shared `sccore` library and Rust binaries.

It provides:

- binary protocol parsing and serialization
- Ed25519 and X25519 cryptographic helpers
- notarized ledger validation and replay
- Android JNI exports
- the `scserver` and `sctracker` executables
- Raft quorum support for server ledger records

Run Rust tests:

```bash
cd core
cargo test
```

Build the Android JNI library:

```bash
./scripts/build-core.sh
```

For the Yggdrasil process, check out the pinned source commit from [NOTICE](./NOTICE),
apply the SOCKS and settings patches normally, then apply the dynamic connect API
patch with `git apply --unidiff-zero scripts/patches/yggdrasil-lite-connect-api.patch`.
Then run:

```bash
YGG=/path/to/patched/yggdrasil-lite ./scripts/build-ygg.sh
```

Both scripts build ARM64 and ARMv7 native binaries into the ignored
`app/src/main/jniLibs/` directory. The Android release workflow builds them from source.

## Linux server

The release bundle contains:

- `stayconnect-scserver-linux-x86_64`
- `stayconnect-sctracker-linux-x86_64`
- `stayconnect-tcp-node-linux-x86_64`
- Linux server setup documentation

The server supports:

- P2P block and peer synchronization
- a file-backed ledger
- Raft quorum replication
- a local or externally managed Yggdrasil overlay node
- Yggdrasil-NG peer discovery through a separate tracker
- optional initial administrator configuration with `SC_ADMIN`

The server listens on a loopback HTTP port by default and publishes Yggdrasil P2P endpoints through the overlay network.

Basic Linux build:

```bash
./scripts/build-server-linux.sh
```

The script requires Linux x86_64 and builds the server, tracker, and bundled `tcp_node`.

For server installation and quorum setup, see [Linux server guide](./docs/server-linux.md).

## Server configuration

Important `scserver` environment variables:

| Variable | Purpose |
|---|---|
| `SC_DATA` | Data directory for the ledger, Raft state, P2P blocks, keys, and peer records |
| `SC_PORT` | Loopback HTTP port, default `8090` |
| `SC_HOST` | HTTP bind address |
| `SC_PUBLIC_PORT` | Yggdrasil P2P port, default `7700` |
| `SC_ADMIN` | Initial 64-character hex Ed25519 public key |
| `SC_QUORUM_BOOTSTRAP` | Create a new one-node quorum only during first genesis startup |
| `SC_BOOTSTRAP` | Comma-separated initial P2P URLs |
| `SC_CLUSTER_SERVERS` | Additional URLs to advertise |
| `SC_YGG_ADDR` | External Yggdrasil IPv6 address when using `SC_YGG_NODE=off` |
| `SC_YGG_NODE` | Set to `off` to manage `tcp_node` externally |
| `SC_SOCKS` | SOCKS5 proxy address for P2P traffic |
| `SC_SYNC_INTERVAL_SECS` | P2P synchronization interval |
| `SC_MAX_BLOCKS` | Maximum P2P block-store size |

`SC_PRIMARY_URL` is no longer supported. Quorum clusters use Raft membership management instead.

For a one-node quorum:

```bash
mkdir -p data
SC_DATA=./data SC_QUORUM_BOOTSTRAP=true ./stayconnect-scserver-linux-x86_64
```

Do not enable quorum bootstrap on subsequent starts or on joining nodes.

## Build Android

Prerequisites:

- Android SDK
- Android NDK
- Rust toolchain
- Java 17

Build and test:

```bash
./gradlew testDebugUnitTest
./gradlew assembleRelease \
  -PreleaseVersionCode=54 \
  -PreleaseVersionName=7.7
```

Release builds use signing values from `ANDROID_*` environment variables or `keystore.properties`.

For details, see [Android build documentation](./docs/PROTOCOL.md) and the release workflow in [`.github/workflows/release.yml`](.github/workflows/release.yml).

## Protocol

The binary protocol is documented in [docs/PROTOCOL.md](./docs/PROTOCOL.md).

Important conventions:

- Binary integers are big-endian
- Length-prefixed values use unsigned varint encoding
- Object IDs are SHA-256 hashes of the signed payload
- Ed25519 keys sign owner and notarized ledger operations
- X25519 and HKDF wrap record and key-sharing secrets
- A ledger entry references the previous entry hash
- Ledger entries are replayable by independent nodes

## Ledger and administration

The notary engine validates transactions, updates balances, and emits signed ledger entries. Ledger operations include registration, publishing, confirmation, purchases, refunds, administration, membership, replacement, OCR services, and distributed key records.

Server clusters replicate the ledger through Raft. Nodes can forward client requests to the elected leader. Ledger writes require quorum commit; read-only access remains available from retained local state where the implementation permits it.

The Rust server, Android engine, and Kotlin wrappers share protocol formats, but the user-facing implementation is still evolving. The phone's simplified notary mode and server quorum mode are separate deployment modes.

## Tests

Run Android tests:

```bash
./gradlew testDebugUnitTest
```

Run Rust core tests:

```bash
cd core
cargo test
cargo test --features ygg-ng-tracker,server-quorum
```

Run rainbow-table tests:

```bash
cd rainbow
cargo test
```

## Known implementation boundaries

- Distributed admin-group keys are currently implemented as ledger protocol structures. Threshold or multi-admin signing policy may still require future protocol work.
- Hardware attestation is available in some Android/server paths but is not the default trusted setup for all deployments.
- P2P and ledger storage are separate state domains.
- Offline operation and replay behavior vary by deployment mode.
- Release signing credentials must be kept outside source control.

## Release build

On pushes to `main`, GitHub Actions `.github/workflows/release.yml` can build:

- Linux `scserver`
- Linux `sctracker`
- Linux `tcp_node`
- Signed Android APK

The workflow creates a GitHub release named `stayConnect 7.7.<run-number>` with a tag such as `main-<run-number>-<attempt>`.

For reproducible Android updates, keep and protect the original release keystore.

## License

stayConnect source is licensed under MPL-2.0; see [LICENSE](./LICENSE). The release publishes
the pinned Yggdrasil-lite source archive, local SOCKS patch, license text, and source provenance
alongside the Android APK and Linux binaries.
