# Distributed P2P File Storage (Go)

A decentralized, peer-to-peer file store written in Go. Every node is both client and server: a file stored on one node is written to its local disk, encrypted with AES-256 (CTR mode) and streamed to every connected peer. If the node loses its local copy, it fetches the encrypted replica back from the network and decrypts it.

This is a fork of [anthdm/distributedfilesystemgo](https://github.com/anthdm/distributedfilesystemgo) (Anthony GG's "foreverstore"), which I used as a reference design and then extended. See **What I changed** below.

## Architecture

| Layer | Files | Job |
|---|---|---|
| Transport | `p2p/transport.go`, `p2p/tcp_transport.go` | `Transport` / `Peer` interfaces + TCP implementation: listen, dial, one read loop per peer |
| Framing | `p2p/encoding.go`, `p2p/message.go` | 1-byte frame tag: `0x1` = control message (gob), `0x2` = raw stream |
| Storage | `store.go` | key → SHA-1 → nested 5-char folders (content-addressable layout), streamed reads/writes |
| Crypto | `crypto.go` | streaming AES-256-CTR with a random 16-byte IV prepended, 32 KB buffer |
| Protocol | `server.go` | `MessageStoreFile` / `MessageGetFile`, broadcast, replication, network fetch |

Control messages and raw file streams share one TCP connection. When the read loop sees the `0x2` tag it pauses on a `sync.WaitGroup`, and the handler reads exactly N bytes with `io.LimitReader` and then releases the socket. That way the read loop never consumes file bytes.

## What I changed

1. **Constant-memory replication.** The original `Store()` tee'd the whole input into a `bytes.Buffer` so it could re-send it to peers after the disk write, so memory grew linearly with file size. `Store()` now streams the input to disk, re-opens the file and streams it through `copyEncrypt` (32 KB buffer) to all peers with an `io.MultiWriter`.

   | Storing a 256 MB file | bytes allocated |
   |---|---|
   | original `Store()` | 512 MB |
   | streaming `Store()` | 0.1 MB |

   The 3-node demo with a **1 GB** file (`go run . -mb 1024`) peaks at about **2 MB of heap in use**, and the file fetched back from the network matches the original SHA-256.
2. **Race-free peer map.** `broadcast`, `Get` and the handlers read the peer map without the lock while `OnPeer` wrote to it. The map is now guarded by a `sync.RWMutex`, and callers iterate over a snapshot.
3. **File handles are closed.** Written and read files were never closed. That's a file-descriptor leak, and on Windows it also makes deletes fail. Fixed in `store.go`, `Get` and the handlers.
4. **Full IV read.** `copyDecrypt` reads the IV with `io.ReadFull` instead of a single `Read`, which may legally return fewer than 16 bytes.
5. **Windows-safe storage folders.** The storage root is derived from the port (`3000_network`), because `:` isn't valid in Windows paths.
6. **Tests:** a constant-memory test (`TestStoreUsesConstantMemory`) and an end-to-end test over real TCP (`TestReplicateAndFetchLargeFile`, 64 MB, checks the SHA-256).

## Run

```bash
go test ./... -v          # unit + end-to-end tests
go run .                  # 3 nodes: store 20 files, delete local copies, fetch them back
go run . -mb 2048         # large-file demo: 2 GB file, reports peak heap and SHA-256 check
```

## Known limitations / next steps

- `time.Sleep` coordination → explicit ACKs and request IDs
- control messages are read with a single `Read` → length-prefixed frames
- AES-CTR has no integrity → AES-GCM per chunk; no peer authentication → mutual TLS / handshake
- replicates to every direct neighbor → replication factor + consistent hashing, chunked downloads, DHT lookup
