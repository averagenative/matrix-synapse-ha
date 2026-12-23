# Security policy

## Report a vulnerability

Report a vulnerability privately. Do not open a public issue or pull request.

Use GitHub's private vulnerability reporting on this repository: open the
Security tab and choose "Report a vulnerability" (a security advisory).

Include:

- The version or commit, and the mode (manual or automatic).
- What an attacker needs: network position, credentials, access to a node.
- The steps to reproduce, or a proof of concept.
- What the attacker gains: for example data read, data changed, a second
  writable primary, a stopped cluster.
- Logs with secrets removed. Never send passwords, join tokens, `ca.key` or
  `secrets.yaml`.

This is a volunteer project. We answer on a best-effort basis. We promise no
response time and no fix time, and we offer no bounty. We credit you in the fix
if you want.

## Supported versions

We fix vulnerabilities in the latest release and in `main`. Older releases get
no fixes. Upgrade first.

## Trust model

A cluster has three nodes and a private link between them.

**Data nodes.** Both data nodes are fully trusted. They hold the database,
Synapse's signing key and every password. Anyone who controls a data node
controls the homeserver.

**The issuing node.** One data node, the one that ran `synha auto init`, holds
the cluster CA key (`config/auto/ca.key`). Whoever has the key can issue a
certificate that every member trusts. Keep it off other machines, and keep an
encrypted backup.

**The witness.** The witness is trusted less. It holds only the CA certificate,
its own certificate and key, and the etcd settings. It holds no password and
no cluster token. It cannot enroll as a data node, because join tokens are per
node and work once. It has no engine socket and runs no Postgres or Synapse.

There is no etcd role-based access control, though. A compromised witness can
read and write every etcd key and change the membership. It can disrupt the
cluster. It cannot read the database or the signing key.

**The private link.** The three nodes must be connected by an encrypted
private link: WireGuard or Tailscale. A bare LAN is not enough, for the reasons
below.

## What is encrypted

- **etcd.** Peer and client traffic uses mutual TLS with certificates from the
  cluster CA.
- **Enrolment.** `synha auto join` and `synha witness init` use TLS. The joining
  node checks the issuing node's CA against the SHA-256 pin that
  `synha auto init` prints, and only then sends its join token. The issuing
  node shows its cluster settings (members, addresses, ports, timings), and
  answers anything that depends on node IDs or settings, only to a caller with
  a pending join token. Without one, it says only whether it is the issuing
  node, with its node ID and cluster name.
- **The start guard.** The Patroni image reads etcd over TLS.

## What is not encrypted

These rely on the encrypted private link:

- The agents' peer API. It is plain HTTP with a bearer cluster token. In
  manual mode, that token also authorizes demote and join.
- Postgres replication. The password is protected by SCRAM. The data is not
  encrypted.
- Patroni's REST API. Basic authentication guards changes.
- Synapse's database connection.
- The control traffic of file sync. File sync itself runs over SSH.

## Secrets at rest

- The files under `config/auto/` and the configuration directory have mode
  0600. Certificates and public keys have mode 0644.
- synha sends passwords to Postgres only as SCRAM verifiers, which it
  computes itself. No password reaches a command line or the server log.

## Secrets in the environment and on command lines

Some secrets stay in environment variables or on command lines. This list is
complete as far as we know:

- `POSTGRES_PASSWORD` is in the Synapse container's environment. The one-shot
  configuration step uses it. The same password is in `homeserver.yaml` in the
  same volume.
- Join tokens are on the command line of `synha auto join` and
  `synha witness init`. A token works once, for one node, and expires
  (24 hours from `auto init`; one hour from `allow-enroll` by default). Use
  `--token @file` to keep it out of the process list and the shell history.
- `patroni.yml` holds the replication, rewind and REST passwords. It has mode
  0600. The image copies it into the Patroni container's private `/run`.

## Known limits

- etcd has no role-based access control. Any certificate from the cluster CA
  can read and write every key.
- synha has no certificate revocation. A re-issued certificate does not revoke
  the old one. If a key leaks, you start over with a new CA.
- The CA cannot be renewed in place. Leaf certificates expire with it, 10
  years after `synha auto init`.
- The agent container has the container engine socket on a data node. That is
  equivalent to root on the host. Protect the agent image and its API.
