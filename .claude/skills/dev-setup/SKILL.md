---
name: dev-setup
description: Local developer setup - regenerating the gitignored pom.xml files IntelliJ imports from pom.yml (and why child POMs need relativePath ../pom.yml), and creating and trusting the broker's dev TLS certificate (devcert.pfx, mkcert, MESSAGEBUS_CERT_PASSWORD, NODE_EXTRA_CA_CERTS). Use after editing any pom.yml, when IDE import breaks, or when a client fails with a TLS/certificate error against the local broker.
---

# Developer setup

## IDE import

IntelliJ's Maven importer only reads `pom.xml`, so generate one per POM (gitignored, not the source of
truth). After editing any `pom.yml`, refresh them all with one run from the root; it covers every module:

```
mvn io.takari.polyglot:polyglot-translate-plugin:translate -Dinput=pom.yml -Doutput=pom.xml
```

Child POMs name their parent with `relativePath: ../pom.yml`. Maven's default `../pom.xml` does not
exist on a clean checkout, and without the explicit path the parent is looked up remotely and fails.

## Dev certificate

The broker serves `broker/devcert.pfx` (PKCS12, password `MESSAGEBUS_CERT_PASSWORD`, default
`messagebus`; gitignored). Who needs it trusted:
- browsers (the monitor): the OS store;
- Node clients: Node ignores the OS store, so set `NODE_EXTRA_CA_CERTS` to the issuing CA's PEM;
- Java clients: no. `Channels.connect` uses `WebSocketConnection.trustingLocalhostClient()`.

To create one with mkcert:

```
mkcert -install                                  # trusts mkcert's CA in the OS store
mkcert -pkcs12 -p12-file broker/devcert.pfx localhost 127.0.0.1 ::1
# Node: NODE_EXTRA_CA_CERTS="$(mkcert -CAROOT)/rootCA.pem"
```

mkcert's PKCS12 password is `changeit`, so either set `MESSAGEBUS_CERT_PASSWORD=changeit` or re-export
the file with `messagebus`.
