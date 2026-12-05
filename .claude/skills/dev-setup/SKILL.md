---
name: dev-setup
description: Local developer setup - creating and trusting the broker's dev TLS certificate (devcert.pfx, mkcert, MESSAGEBUS_CERT_PASSWORD, NODE_EXTRA_CA_CERTS). Use when a client fails with a TLS/certificate error against the local broker.
---

# Developer setup

## Dev certificate

The broker serves `broker/devcert.pfx` (PKCS12, password `MESSAGEBUS_CERT_PASSWORD`, default
`changeit`, which is what mkcert sets; gitignored). Who needs it trusted:
- browsers (the monitor): the OS store;
- Node clients: Node ignores the OS store, so set `NODE_EXTRA_CA_CERTS` to the issuing CA's PEM;
- Java clients: no. `Channels.connect` uses `WebSocketConnection.trustingLocalhostClient()`.

To create one with mkcert:

```
mkcert -install                                  # trusts mkcert's CA in the OS store
mkcert -pkcs12 -p12-file broker/devcert.pfx localhost 127.0.0.1 ::1
# Node: NODE_EXTRA_CA_CERTS="$(mkcert -CAROOT)/rootCA.pem"
```
