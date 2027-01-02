---
kind: explanation
watches:
  - nix/tests/a-pod-has-a-network-of-its-own.nix
  - nix/tests/a-pod-on-one-machine-reaches-a-pod-on-another.nix
  - nix/tests/what-a-network-policy-forbids-does-not-pass.nix
checked: 2026-12-31
seal: 939ca7b5ee70
---
# How a pod reaches another, and finds it by name

Every node has its own range of pod addresses, and every other node routes to
it. No packet is wrapped, and a pod sees the address of the pod that asked.

```mermaid
flowchart LR
  subgraph ant["ant · 10.0.0.1 · 10.244.0.0/24"]
    A["pod 10.244.0.7"] --> AB["bridge engenho0"]
  end
  subgraph bee["bee · 10.0.0.2 · 10.244.1.0/24"]
    BB["bridge engenho0"] --> B["pod 10.244.1.4"]
  end
  AB -- "10.244.1.0/24 via 10.0.0.2" --> BB
```

| Who | Does what |
| --- | --- |
| The leader (`pod_ranges`) | gives each Node a range, `spec.podCIDR`; a Node keeps its range until it is gone |
| Every node (`pod_network`) | routes each other range to the `InternalIP` of its node; its routes carry protocol 177, and it touches no other |
| Every node, with `cni_config` | writes the file its container runtime attaches pods with, and gives a pod the node's address when it talks to somebody who is no pod |

## Names

Every node answers every name from its own copy of the history, so a name is
known where the others are out of reach.

| Asked | Answered |
| --- | --- |
| `web.shop.svc.cluster.local`, or `web` from a pod in `shop` | the address of the Service; without one of its own, the pods behind it |
| `db-0.db.shop.svc.cluster.local` | one pod of a `StatefulSet` |
| `_http._tcp.web.shop.svc.cluster.local` (`SRV`) | port and name |
| an address of the system (`PTR`) | the name it has here |
| any other name | what the machine's own resolver says |

| Who asks | |
| --- | --- |
| A pod in a container (`cri`) | ✅ is told of it; `dnsPolicy` and `dnsConfig` mean what they do upstream |
| A native pod, a `podman` pod | ➖ has the machine's own resolver; it can ask `169.254.20.10` |

## Settings

| `networking.` | Default | |
| --- | --- | --- |
| `pod_network` | `node_ranges` | `off`: somebody else sees to it, and engenho's routes are taken away |
| `pod_cidr` | `10.244.0.0/16` | what the ranges are cut from; it does not change once ranges are given |
| `node_prefix` | `24` | about 250 pods a node, and 256 nodes in the default range |
| `pod_names` | `system` | whom a native pod with its own network asks: what its `dnsPolicy` says; `none`: only whom its `dnsConfig` names |
| `dns` | `auto` | the daemon answers names where it runs as root and routes Services; `on`, `off` |
| `dns_listen_addr` | `169.254.20.10:53` | engenho puts a link-local address on the machine; any other must be there |
| `cluster_domain` | `cluster.local` | what every name ends in |
| `cni_config` | none | for example `/etc/cni/net.d/10-engenho.conflist`; it needs the plugins `bridge`, `host-local` and `portmap` |
| `native_pods` | `host` | `own`: a native pod has an interface and an address of its own, out of its node's range (Linux) |
| `pod_link` | `engenho` | `cni`: the plugins that the first file in `/etc/cni/net.d` names make that interface and give the address |
| `cni_plugins` | `/opt/cni/bin` | where those plugins are |
| `policy` | `computed` | `enforce`: the network policies are in the kernel of the pod's node before its first program runs (Linux) |
| `policy_covers` | `selected` | `all`: a pod that no policy selects is shut too |

By default a native pod has no network of its own. It is found where its machine is:
`runtime.native_pod_address` is `auto` (the machine's address in a shared
system, the loopback on a machine that is alone), `node` or `loopback`.

With `native_pods: own`:

| | |
| --- | --- |
| ✅ | two pods on one machine use the same port, and each has its own loopback |
| ✅ | the address and the network stay while engenho starts again |
| ✅ | a pod that runs keeps the network it started with; the setting is for the next one |
| ➖ | a pod with `hostNetwork: true` has its machine's network |
| ✅ | it has a resolv.conf of its own, and does not see the machine's `nscd` |
| ⚠️ | where `/etc/resolv.conf` is a link into `/run/systemd`, an enclosed pod has none |
| ❌ | `hostPort` of a native pod |

With `pod_link: cni` as well:

| | |
| --- | --- |
| ✅ | the plugins that made a link take it away, whatever the file says by then |
| ✅ | without a file that can be read, the pod does not start and says why |
| ➖ | `networking.pod_network: off` is allowed: the addresses are the plugins' |
| ⚠️ | with `policy: enforce`, a pod whose address is outside `pod_cidr` does not start |
| ⚠️ | on a bridge, `net.bridge.bridge-nf-call-iptables` must be 1 or no policy sees what pods of one machine send each other; the NixOS module sets it |

The five settings of a pod's network are values of the chart too:
`config.file.data.networking`.

A pod's network is `/run/netns/engenho-…-<uid>`, so `ip netns exec` goes into it.

With `policy: enforce`:

| | |
| --- | --- |
| ✅ | `from`, `to`, ports, ranges of ports and named ports, `matchExpressions`, `ipBlock` with `except` |
| ✅ | a rule that is taken away ends the connections it had allowed |
| ✅ | what a pod sends to its own machine is held too |
| ✅ | a pod with `kakoi.pleme.io/network: enforce` is shut but for what a policy allows |
| ✅ | a rule that cannot be read allows nothing |
| ✅ | who answers names counts as a pod `k8s-app: kube-dns` of `kube-system` |
| ✅ | while the kernel does not show the filter what passes on `engenho0`, no policy is called held |
| ✅ | a pod that may send to the system only gets the system's names only; any other is refused |
| ✅ | a namespace with the annotation `engenho.io/names: own` learns no name of another namespace, forward or reverse |
| ⚠️ | a pod of a container runtime that has no address in its status yet is told every name of the system |
| ➖ | what the machine itself sends its pods passes, as upstream has it |
| ➖ | a pod of a container runtime is held as soon as it has an address, not before it starts |
| ❌ | a pod that shares its machine's network is held by nothing |

## A namespace without a road out

`engenho.io/airgap: closed` on a namespace airgaps it. An `Environment` with
`airgap: true` gets one that says so; `off`, or nothing, and it is as any other.

```mermaid
flowchart LR
  subgraph shut["namespace · engenho.io/airgap: closed"]
    P["pod"] <--> Q["pod"]
  end
  P --> N["who answers names"]
  P -. "no road" .-x W["the world"]
  O["any other pod"] -. "shut" .-x Q
```

| | |
| --- | --- |
| ✅ | its pods have roads to the pods, the services and the names of the system, and none to anything else |
| ✅ | they reach each other only as far as a policy allows, and nobody else whatever it allows |
| ✅ | a service whose other end is outside leads nowhere |
| ✅ | they learn no name but their own |
| ✅ | a pod does not start in it where the node cannot keep that: on its machine's network, in a container runtime, with `pod_link: cni`, or with `policy: computed` |
| ✅ | a word that is not known closes it, and starts nothing |
| ⚠️ | a pod that runs already keeps the roads it has; it is refused when a container of it starts again |
| ⚠️ | its own machine still reaches it, as upstream has it |
| ✅ | in an `Environment`, nothing starts before every road was tried from inside and found shut (`airgap.roads` in the maker's chart) |
| ❌ | the roads are not tried again later, nor from outside |

The rules are the chains `ENGENHO-POLICY`, `ENGENHO-IN-<address>` and
`ENGENHO-OUT-<address>`. Set back to `computed`, the next start takes them away.

## What it needs, and what it does not do

| | |
| --- | --- |
| ✅ | the nodes share a network, or a router between them knows the ranges |
| ⚠️ | in a cloud, the check of source and destination is off on each machine |
| ❌ | it does not encrypt: a pod's traffic is as readable as the network is |
| ❌ | a Mac routes nothing; its native pods are found at its address |
| ❌ | IPv6 ranges |

Proof: `nix/tests/a-pod-on-one-machine-reaches-a-pod-on-another.nix`,
`nix/tests/a-pod-has-a-network-of-its-own.nix`,
`nix/tests/what-a-network-policy-forbids-does-not-pass.nix`,
`nix/tests/a-second-environment-on-one-host-meets-nothing-of-the-first.nix`,
`nix/tests/an-airgap-is-off-until-it-is-asked-for-and-then-closed-before-anything-starts.nix`,
`nix/tests/nothing-starts-behind-an-airgap-until-the-closing-is-proven.nix`,
`nix/tests/a-try-that-could-not-have-succeeded-proves-nothing.nix`,
`nix/tests/an-airgap-is-tried-from-inside-and-outside-for-as-long-as-it-lives.nix`,
`nix/tests/a-plugin-of-the-machine-links-a-pod.nix`, and
`a_service_name_resolves_on_every_node` in `engenho/tests/joins_a_system.rs`.

Up: [the spec](../spec/MAP.md) § Reach. Across: [JOINING.md](JOINING.md),
[CNI-CSI-PROGRAMME.md](CNI-CSI-PROGRAMME.md).
