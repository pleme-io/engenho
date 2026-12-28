# How a machine is let into a system

A machine joins with one claim. It never holds the system's private key.

```mermaid
sequenceDiagram
  participant N as new machine
  participant M as any member
  participant H as a member that holds the key
  N->>M: my own public key, sealed with the claim
  M->>M: is the claim open? write down who used it
  M-->>N: you are a member; the history follows
  N->>M: what does every member share?
  M-->>N: the CA certificate, the token key
  N->>H: sign my certificates
  H-->>N: certificates that end, over keys only N has
```

| What | Without a claim | With a claim |
| --- | --- | --- |
| Holds the CA key | ✅ on every machine | ❌ never |
| Can let others in | ✅ | ✅ by claims, not by its own secret |
| Its certificates | signed at home | signed by a member that holds the key, kept in `pki/signed.json` |
| Starts while no signer is there | ✅ | ✅ with what was signed before |

## Let one in

1. Open a claim. It is a Kubernetes bootstrap token, a Secret, with one more usage. Tokens
   that `kubeadm` makes do not open anything here.

   | Field | Value |
   | --- | --- |
   | name, namespace | `bootstrap-token-<id>`, `kube-system` |
   | type | `bootstrap.kubernetes.io/token` |
   | `token-id` | `<id>`: six of `a-z 0-9` |
   | `token-secret` | `<proof>`: sixteen of `a-z 0-9` |
   | `expiration` | when it ends, for example `2027-01-01T00:10:00Z` |
   | `usage-bootstrap-membership` | `true` |

2. Put `<id>.<proof>` in a file on the new machine and name it:

   ```yaml
   cluster:
     shared:
       name: <the system>
       claim_path: /run/engenho/claim
       identity_key_path: /var/lib/engenho/mesh/node.key
       seeds: ["10.0.0.1:7946"]
   fabric:
     quic:
       bind: 10.0.0.2:7946
   ```

| Then | |
| --- | --- |
| The same machine asks again | ✅ until the claim ends |
| Another machine shows the same claim | ❌ `another machine used this claim` |
| The claim ended, or has no end | ❌ |
| The file is gone after the machine is in | ✅ it is not needed |

## What a member is trusted with

⚠️ A member is a full member. It holds the whole history, and the key that
service account tokens are signed with. A claim is as strong as that: keep it
for minutes.

⚠️ Today only a machine with `ca_key_path` signs. If none is there when a
certificate ends, the machine keeps the old one and asks again.

Up: [the spec](../spec/MAP.md) § Joining. Across:
[EVERY-NODE-ONE-CLUSTER.md](EVERY-NODE-ONE-CLUSTER.md),
[CONTROL-PLANE.md](CONTROL-PLANE.md).
