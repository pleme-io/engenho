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

## What may pass

A `NetworkPolicy` is held by the packet filter (`iptables`) of the machine its
pods run on. A pod that some policy selects is closed in the directions the
policy names, and open to what they list.

| | |
| --- | --- |
| ✅ | both selectors of a peer, `matchExpressions`, `except`, port ranges, a port by its name |
| ✅ | the machine always reaches its own pods: a probe comes from there |
| ✅ | who answers names counts as a pod `k8s-app: kube-dns` of `kube-system` |
| ✅ | the object says what holds: `engenho.io/network-policy-enforcement: Installed`, or `Computed` with an event when it restricts nothing |
| ⚠️ | an open connection goes on when a policy closes its pod |
| ⚠️ | the rules follow the address of a pod by a moment; what must be closed first waits for it |
| ⚠️ | on a bridge, two pods of one node pass by the filter unless the kernel has `br_netfilter`; then nothing is called held |
| ❌ | a native pod: it has the address of its machine |

## Settings

| `networking.` | Default | |
| --- | --- | --- |
| `pod_network` | `node_ranges` | `off`: somebody else sees to it, and engenho's routes are taken away |
| `pod_cidr` | `10.244.0.0/16` | what the ranges are cut from; it does not change once ranges are given |
| `node_prefix` | `24` | about 250 pods a node, and 256 nodes in the default range |
| `pod_attachment` | `bridge` | `routed`: each pod has a link of its own (the plugin `ptp`), so the node routes and filters all it sends, with no kernel module |
| `network_policies` | `held` | `computed`: policies restrict nothing, and say so |
| `dns` | `auto` | the daemon answers names where it runs as root and routes Services; `on`, `off` |
| `dns_listen_addr` | `169.254.20.10:53` | engenho puts a link-local address on the machine; any other must be there |
| `cluster_domain` | `cluster.local` | what every name ends in |
| `cni_config` | none | for example `/etc/cni/net.d/10-engenho.conflist`; it needs the plugins `bridge`, `host-local` and `portmap` |

A native pod has no network of its own. It is found where its machine is:
`runtime.native_pod_address` is `auto` (the machine's address in a shared
system, the loopback on a machine that is alone), `node` or `loopback`.

## What it needs, and what it does not do

| | |
| --- | --- |
| ✅ | the nodes share a network, or a router between them knows the ranges |
| ⚠️ | in a cloud, the check of source and destination is off on each machine |
| ❌ | it does not encrypt: a pod's traffic is as readable as the network is |
| ❌ | a Mac routes nothing; its native pods are found at its address |
| ❌ | IPv6 ranges |

Proof: `nix/tests/a-pod-on-one-machine-reaches-a-pod-on-another.nix`, and
`the_filter_drops_what_no_way_lets_through`,
`a_service_name_resolves_on_every_node` in `engenho/tests/joins_a_system.rs`.

Up: [the spec](../spec/MAP.md) § Reach. Across: [JOINING.md](JOINING.md),
[CNI-CSI-PROGRAMME.md](CNI-CSI-PROGRAMME.md).
