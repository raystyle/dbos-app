<div align="center">
  <img src="assets/logo.png" alt="grip logo" width="170">
  <h1>grip</h1>
  <h4>tls handshake inspector + fingerprinter</h4>
  <br>
  <a href="https://github.com/yourpwnguy/grip">
    <img src="https://img.shields.io/badge/rust-1.88+-ff9e64?labelColor=1C2325&style=for-the-badge">
  </a>
  <a href="https://github.com/yourpwnguy/grip/issues">
    <img src="https://img.shields.io/github/issues/yourpwnguy/grip?color=ff9e64&labelColor=1C2325&style=for-the-badge">
  </a>
  <a href="https://github.com/yourpwnguy/grip/stargazers">
    <img src="https://img.shields.io/github/stars/yourpwnguy/grip?color=fab387&labelColor=1C2325&style=for-the-badge">
  </a>
  <a href="./LICENSE">
    <img src="https://img.shields.io/github/license/yourpwnguy/grip?color=FCA2AA&labelColor=1C2325&style=for-the-badge">
  </a>
  <br>
  <br>
</div>

---

`grip` is a TLS handshake inspector and fingerprinter. It reads a handshake from a live server or from a pcap file, parses the raw bytes itself, and reports the JA3, JA4 and JA4S fingerprints along with the negotiated parameters and certificate details.

It doesn't use a TLS library to do the handshake. `grip` builds the ClientHello, sends it over a raw TCP socket, and reads the ServerHello field by field, so the fingerprints come from the bytes that actually went over the wire.

Most tools only cover part of this. `openssl s_client` shows the certificate and cipher but no fingerprints, a packet capture gives you the handshake but you still have to hash it yourself, and `testssl.sh` scans a server rather than fingerprinting a client. `grip` does the handshake, parsing and fingerprinting in one command.

## Features

- **live mode**: connects to a host, sends a ClientHello, and reports what the server negotiated
- **pcap mode**: reassembles TCP streams and fingerprints every ClientHello in a capture
- **fingerprints**: JA3, JA4 and JA4S computed from raw bytes, with GREASE filtered before hashing
- **certificates**: subject, issuer, SANs, expiry, SHA-256, CT log count, and the full chain
- **client lookup**: matches a fingerprint against a built-in database of known clients
- **output**: human-readable report, JSON, or a single fingerprint value for scripts
- **raw dump**: hex dump of the ClientHello and ServerHello

## Installation

### From source

```bash
git clone https://github.com/yourpwnguy/grip.git
cd grip
cargo install --path .
```

### Using cargo

```bash
cargo install grip
```

### Pre-built binaries

Check the [releases page](https://github.com/yourpwnguy/grip/releases) for builds for linux, macos, and windows.

## Usage

Run a live probe against a host:

```bash
grip example.com
```

Or analyze a pcap file:

```bash
grip --pcap capture.pcap
```

A few common options:

```bash
grip example.com:8443             # custom port
grip --format json example.com    # JSON output
grip --quiet example.com          # fingerprint only
grip --raw example.com            # raw hello bytes in hex
grip --verbose example.com        # dns, timing, and byte counts on stderr
grip --lookup example.com         # match the fingerprint against the client database
grip --cert-chain example.com     # show every certificate in the chain
```

Pcap options:

```bash
grip --pcap capture.pcap --filter 192.168.1.5
grip --pcap capture.pcap --unique
grip --pcap capture.pcap --sort-by count
```

`--filter` limits the table to one source IP, `--unique` shows each fingerprint once, and `--sort-by` accepts `ip`, `fingerprint`, or `count`.

By default live mode shows all three fingerprints. `--ja3`, `--ja4` and `--ja4s` limit the output to one, and `--all-fp` turns all of them back on.

Run `grip --help` for the full flag list.

## Example output

```text
$ grip example.com
  grip  ·  live handshake  example.com:443 ──────────────────────────────────────────────────────

  negotiated ───────────────────────────────────────────────────────────────────────────────────────
    tls version      TLS 1.3
    cipher suite     TLS_AES_128_GCM_SHA256  0x1301
    key exchange     X25519
    sni              example.com  hostname
    offered          TLS 1.3 · TLS 1.2

  certificate ──────────────────────────────────────────────────────────────────────────────────────
    subject          CN=example.com
    issuer           C=US, O=SSL Corporation, CN=Cloudflare TLS Issuing ECC CA 3
    sans             example.com  *.example.com
    expires          2027-02-22   (58 days)
    sha-256          56986996436e5efd8e9355479c92c97ac3a5c1d25699783239674cb44d0c5220
    ct logs          1 sct embedded

  fingerprints ─────────────────────────────────────────────────────────────────────────────────────
    ja3              d879bc8777862a634eecc81a0d21e701
    ja4              t13d1305h2_bda08f0cbb17_c83d862dc2aa
    ja4s             t13d020000_1301_1acd28cc39f1
```

### JSON output

```json
{
  "target": "example.com:443",
  "negotiated": {
    "tls_version": "TLS 1.3",
    "offered_versions": [
      "TLS 1.3",
      "TLS 1.2"
    ],
    "cipher_suite": "TLS_AES_128_GCM_SHA256",
    "cipher_hex": "0x1301",
    "key_exchange": "X25519",
    "alpn": null,
    "sni": "example.com",
    "sni_is_ip": false
  },
  "certificate": {
    "subject": "CN=example.com",
    "issuer": "C=US, O=SSL Corporation, CN=Cloudflare TLS Issuing ECC CA 3",
    "sans": [
      "example.com",
      "*.example.com"
    ],
    "expires": "2027-02-22   (58 days)",
    "sha256": "56:98:69:96:43:6e:5e:fd:8e:93:55:47:9c:92:c9:7a:c3:a5:c1:d2:56:99:78:32:39:67:4c:b4:4d:0c:52:20",
    "ct_logs": "1 sct embedded"
  },
  "cert_chain": null,
  "fingerprints": {
    "ja3": "d879bc8777862a634eecc81a0d21e701",
    "ja4": "t13d1305h2_bda08f0cbb17_c83d862dc2aa",
    "ja4s": "t13d020000_1301_1acd28cc39f1",
    "lookup": null
  },
  "raw": null,
  "verbose_info": null
}
```

## How it works

### Raw bytes

A TLS library builds its own ClientHello, with its own cipher list, extension order and GREASE values. If you want to know what a client actually sends, you need the real bytes. `grip` reads them from the socket or the capture and parses every field itself.

### The version field lies

TLS 1.3 ClientHellos still put `0x0303` (TLS 1.2) in the legacy version field. The real version is in the `supported_versions` extension (`0x002b`). Reading only the legacy field labels every TLS 1.3 client as TLS 1.2. `grip` checks the extension when it is there.

### GREASE

RFC 8701 defines reserved values like `0x0a0a` and `0x1a1a` that clients put into cipher lists and extensions to make sure servers ignore unknown values. JA3 and JA4 remove them before hashing. The order matters: remove GREASE first, then sort, then hash. Sorting first gives a different fingerprint for some clients.

### JA3

JA3 is the older fingerprint from Salesforce. It is an MD5 hash over five fields: TLS version, cipher suites, extensions, elliptic curves and point formats. The fields are separated by commas and the values inside each field by dashes, in the order they appeared on the wire.

### JA4

JA4 is the newer fingerprint from FoxIO. It has three parts separated by underscores. The first part is a readable tag with the protocol, version, SNI type, cipher and extension counts, and the first two characters of ALPN. The other two are SHA-256 hashes cut to 12 characters: one over the sorted cipher suites, and one over the sorted extensions and signature algorithms.

The tag is readable on purpose. In `t13d1305h2`, the `13` after `d` is the cipher suite count, `05` is the extension count (SNI and ALPN excluded), and `h2` is the start of the ALPN value.

### JA4S

JA4S is the same idea applied to the ServerHello. It describes the cipher and extensions the server chose.

### Certificates

On TLS 1.2 the Certificate message is in plaintext and `grip` reads it from the raw bytes. On TLS 1.3 it is encrypted, so `grip` opens a second connection with `rustls` to fetch the chain. That connection doesn't verify the certificate. It's there to show what the server presented, including expired and self-signed certificates.

### Pcap reassembly

A ClientHello can span several TCP segments, so looking for `0x16 0x03` in each packet isn't enough. `grip` groups packets by their four-tuple, reassembles them in sequence order, and walks the reassembled stream for TLS records.

References: [FoxIO JA4](https://github.com/FoxIO-LLC/ja4/blob/main/technical_details/JA4.md) and [Salesforce JA3](https://github.com/salesforce/ja3).

## Project structure

```
src/
  tls/      record, ClientHello, ServerHello, certificate and extension parsing
  fp/       JA3, JA4, JA4S fingerprints and known-client lookup
  pcap/     pcap reader, TCP reassembly, ClientHello extraction
  net/      live TCP probe and certificate fallback
  output/   report models and renderers (human, JSON, hex)
  ui/       terminal layout and colors
  cli/      argument parsing and orchestration
  db/       generated fingerprint database
  error.rs  the crate error type
  util/     small helpers
```

See [docs/architecture.md](docs/architecture.md) for the full layout.

## Development

`grip` needs Rust 1.88 or newer. `just` is optional.

```bash
just check     # tests, clippy and formatting
just test
just clippy
just fmt-check
just release
just bench
```

## Limitations

- **TLS only.** `grip` reads TLS handshakes. It doesn't parse HTTP or decrypt application data.
- **TLS 1.3 certs need network access.** The fallback to fetch the certificate opens a second connection to the same host.
- **Static client database.** Fingerprints are compiled in from `assets/fingerprints.csv`. Run `just update-db` to pull the upstream FoxIO mapping, then rebuild.
- **No QUIC or DTLS.** The protocol character in JA4 is always `t`.
- **No live capture.** Pcap mode reads files from disk.
- **IPv4 pcap only.** IPv6 packets and IP fragments are skipped.

## Contributing

Issues and pull requests are welcome. If you add a TLS extension to the parser, add a test with the raw bytes. If you add a client to the database, add it to `assets/fingerprints.csv`.

## License

MIT
