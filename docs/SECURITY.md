---
kind: reference
watches: engenho-kubelet/blue/kakoi/kakoi.b, engenho-kubelet/blue/trust/trust.b, engenho-kubelet/src/kakoi.rs, engenho-apiserver/src/pki_rotation.rs, docs/NETWORK.md#settings
checked: 2027-01-02
seal: 4ed9b436f65b
---
# Security by default

A native pod is secure by what it does not say. The policy is blue: `engenho-kubelet/blue/kakoi/kakoi.b`, loaded under an empty posture. Rust states the facts and applies the verdict (`engenho-kubelet/src/kakoi.rs`). This file says what holds today.

## What a pod gets

| A pod that says nothing | On Linux, with a root daemon |
|---|---|
| Account | its namespace's own: `100000 + blake3(namespace)`, stable and non-root; `runtime.native_accounts` names another range than `100000-165535` |
| Privileges | `no_new_privs`, no capabilities, except `capabilities.add: NET_BIND_SERVICE`, which it keeps with no grant and stays enclosed and filtered (`kakoi::keepable_capabilities`). Any other capability needs the grant |
| Filesystem | its own mount namespace: the host read-only, private `/tmp` and `/var/tmp`, `/root`, `/home`, `/run/secrets`, `/etc/ssh`, `/etc/engenho`, `/var/lib`, `/var/log`, `/srv` hidden unless its own volume lives there |
| Processes | its own `/proc` shows only its account's processes |
| Syscalls | a seccomp filter denies `kakoi::denied_syscalls` with `EPERM`, among them `mount` and the new mount API, `unshare`, `setns`, `ptrace`, `bpf`, `io_uring` and module loading. `clone` with a namespace flag and a kernel crypto or vsock socket answer `EPERM`. `clone3` and any call above `kakoi::newest_allowed_syscall` answer `ENOSYS`, which also closes the x32 range. A call of another architecture kills it. An architecture with no syscall table refuses the pod |
| Its volumes | a declared mount stays writable; `emptyDir` and materialized volumes are handed to its account. With `runtime.native_mounts` on, each is bound at its `mountPath` in a mount namespace of its own, before the enclosure, and seen by no other pod |
| Files | a Landlock domain under the mount namespace, unprivileged and layered: it reads the host, less what is hidden; writes only its writable volumes, its scratch and the plain devices (`kakoi::safe_devices`); runs programs only from the store, its volumes and its scratch; makes no device node |
| Sockets and signals | Landlock scopes it, from ABI 6: no abstract socket and no signal crosses out of its domain, so a second pod with its uid cannot signal it. A command run in it holds the socket scope and not the signal scope, so `kill -HUP 1` and `nginx -s reload` work in an exec. An abstract socket does not cross between a pod's containers either. Pathname sockets: see below |
| Bounds | on a node with delegated cgroups, `pids.max` 4096 and, with no declared limit, `memory.max` of a quarter of the node, never under 1 GiB, and raised to its memory request. A node that cannot write one warns and runs the pod |
| A command run in it | an exec or an exec probe joins its namespaces and takes its account, capabilities, filter and declared environment, never the daemon's |
| Other namespaces | its own IPC, UTS and cgroup namespaces, and a private `/dev/shm`; host sockets such as the nix daemon's, dbus and container runtimes are hidden |

## Its declared capabilities

A pod may carry blue's `access` value as the annotation `kakoi.pleme.io/access`. It only narrows, so writing it takes no grant.

| The access says | The pod gets |
|---|---|
| `effects` lacks `network` | an empty network namespace |
| `effects` lacks `filesystem`, or a volume is not under `writes` | that volume stays read-only |
| `reads` | Landlock reads only those paths and what a program needs at all (`kakoi::runtime_reads`). A path under a hidden directory shows, and only that path, on a kernel with Landlock |
| `effects` holds `process` | programs run from the store and `exec` only |
| `effects` lacks `process` | programs run from the store only. The whole store: it holds no secret, and the closure's requisites are not listed yet |
| `writes` without `filesystem`, `exec` without `process`, `listen` without `network`, a relative path or one in the store, or text that does not read as access | that pod is refused, by name |

`kakoi::capability_rendering` holds a row for each host effect, and a test fails on an effect with none. `haibi` does not yet render this annotation from a Bluefile.

## A pod that asks for its network to be enforced

A node puts `NetworkPolicy` into its kernel where `networking.policy` is `enforce` ([NETWORK.md](NETWORK.md)). By default it only works the rules out: it says so in an event and runs the pod. A pod that must not run without them carries `kakoi.pleme.io/network: enforce`, and starts only where its network is enforced, in every mode of the node.

| The pod | It starts |
|---|---|
| native, its access without `network`, on a node that encloses, or a Mac whose sandbox holds it | ✅ |
| wasm, its access naming no peer and no port | ✅ |
| its access has `network`, or it states none | ❌ until a policy is held in the kernel |
| on a container runtime, or with a root grant, or under `audit` or `off` | ❌ |
| another value than `enforce` | ❌ |

## Root is a grant

`runAsUser: 0`, `privileged`, `allowPrivilegeEscalation: true` and a `capabilities.add` other than `NET_BIND_SERVICE` need the pod annotation `kakoi.pleme.io/root`, whose value is the reason. With no grant that one pod is refused, by name. A grant keeps the daemon's identity and no enclosure.

Only `system:masters` may add or change a grant, on a pod or in a workload's template (`kakoi::admit`, at the API boundary). A controller's own writes are put to the installed webhooks and not to this check, so a grant is caught where a template arrives. Under `audit` a write that `enforce` would refuse logs a warning instead.

A `runAsUser` at pod level now reaches its containers, as Kubernetes specifies. It was silently dropped before.

## A pod's own declarations

| The pod says | With no grant | With a grant |
|---|---|---|
| `hostPID`, `hostIPC`, `seccompProfile: Unconfined`, a `hostPath` of type `CharDevice` or `BlockDevice` | refused, by name | honoured: it keeps no enclosure |
| `seccompProfile: Localhost` or an unknown type, `securityContext.sysctls`, `volumeDevices` | refused: this node has no way to apply them | refused too |
| `seccompProfile: RuntimeDefault` | satisfied: the enclosure's filter is what it gets | runs, with a warning that no filter applies |
| `hostNetwork: true` | runs with the host's network. By default every pod with the network effect has that; with `networking.native_pods: own` only this one does. With an access that lacks `network` it is refused as a contradiction | runs |
| `runAsUser` from 1000 up | **kept as declared.** A pod's own declaration is honoured, since a volume's owner may rest on it. Two pods that name one uid share that identity: each can read the other's files and see its processes. Landlock stops signals between them, and the filter stops `ptrace` | kept |
| `runAsUser` from 1 to 999 | kept, with a warning that it shares that account with any host service running as it | kept |
| `runAsUser` or `runAsGroup` in `runtime.native_accounts` (100000 to 165535) | refused, unless it is its own namespace's account, since the range belongs to the namespaces that hash to it | kept |
| `hostUsers: false`, where `runtime.native_users` names ids for it | runs with users of its own: `runAsUser: 0` needs no grant, and that root is an unprivileged id outside, the same for every pod of the namespace. It stays enclosed, with no capability. `fsGroup` and what the pod is given are its own; a volume that is kept needs `fsGroup` | the grant wins: it has the machine's users |
| `kakoi.pleme.io/resources: divide`, with users of its own | its cgroup is its own to divide: it makes up to 1024 cgroups below it, 16 deep, and bounds them. The limits it was given belong to the machine's root, so it can not raise them. `/sys/fs/cgroup` shows it nothing else. A command run in it stays outside that tree | refused, by name |
| `kakoi.pleme.io/resources: divide` on any other pod, or on a node that bounds none | refused in every mode, by name | the same |
| `hostUsers: false` on any other machine | runs with the machine's users, and a `ConfinementNotEnforced` event says so. This is the default | the same |
| `fsGroup`, `supplementalGroups`, `procMount` other than `Default`, `appArmorProfile`, `seLinuxOptions`, `shareProcessNamespace` | runs, and a `ConfinementNotEnforced` event names each, since this node does not apply it | the same |

`readOnlyRootFilesystem` and `capabilities.drop` hold for every enclosed pod by what the enclosure is. On a grant, a warning says they are not applied.

## A pod on a container runtime

A podman or CRI node puts `kakoi::enclose` in front of its runtime (`engenho-kubelet/src/enclosure_gate.rs`), so a pod that asks for `runAsUser: 0`, `privileged`, `allowPrivilegeEscalation: true` or `capabilities.add` gets the verdict a native pod gets: refused by name with no grant under `enforce`, a `ConfinementNotEnforced` event under `audit`, silence under `off`. With a grant the runtime receives what the pod declares. A pod that declares nothing never reaches blue, so a program that failed to load refuses only what it decides.

Only the refusal crosses. A pod that says nothing keeps the image's own user and the runtime's namespaces, and its `kakoi.pleme.io/access` narrowing is not rendered on a runtime yet. What a runtime applies by itself, such as `sysctls` or a `Localhost` profile, stays its own to judge; who may ask for root, a capability, `hostPID` or `hostIPC` is still kakoi's.

## Certificates renew themselves

`engenho-apiserver/blue/pki/pki.b` names each leaf's lease. The server leaf lasts 90 days and renews every 30; the admin client leaf lasts a year and renews every 90. A leaf belongs to the period the clock is in, so a restart within one period issues the same bytes. The `cert-renewal` driver asks on every node, swaps the server leaf under the live listener with no restart (`engenho-apiserver/src/pki_rotation.rs`), and rewrites `pki/admin.crt`, `pki/admin.key` and each published kubeconfig in place.

A failure keeps the leaf already held, warns and counts in `engenho_cert_renewals_total{result}`, and the next tick tries again. A lease that cannot be read at boot issues a leaf valid to 2100 rather than stopping the API. `runtime.cert_rotation: off` issues leaves valid to 2100 and never renews.

The CA stays, to 2100, and an existing data directory is read as it is: its first boot issues bounded leaves from the same CA and key.

| A client | Sees |
|---|---|
| holding a published kubeconfig at its path | the file rewritten with a new client leaf; nothing to do |
| pinning the CA only | a new serial and dates on the same key; nothing to do |
| holding a kubeconfig copied before this change | a client leaf valid to 2100 that keeps authenticating, since nothing revokes it; only a reseed of the CA retires it |
| holding a kubeconfig copied after this change | a client leaf with at most a year to run, and at least 275 days from the renewal that wrote it; copy it again before then, or a handshake fails as expired |

## A closure is checked before it runs

Before a native pod's first start the kubelet reads every path of each closure the pod names from the node's own store (`nix path-info --recursive --json`) and verifies each signature with ed25519 (`engenho-kubelet/src/closure_trust.rs`). `engenho-kubelet/blue/trust/trust.b` decides. The kubelet is the door, not admission, because a store is per node, a closure may be realised only at that moment, and a controller's write passes no admission. A pod already running is not checked again.

| A path stands on | Under `enforce` |
|---|---|
| a signature that verifies under a trusted key | it runs |
| a content address | it runs |
| a build on this node (Nix's `ultimate`), with `runtime.closure_local_builds: trust`, the default | it runs, and a `ConfinementNotEnforced` event says how many paths |
| nothing, a key this node does not trust, or a signature that does not verify | that pod is `Failed` with reason `ClosureUntrusted`, naming the path |
| a store that cannot be read | that pod is `Failed` with reason `ClosureUntrusted`, naming why |

`audit` runs it and names what `enforce` would refuse; `off` does not read the store. `runtime.closure_signatures` sets this check apart; absent, it follows `runtime.native_security`. `runtime.closure_trusted_keys` replaces the keys the node's Nix store trusts, for a node that wants fewer.

Local builds are trusted by default because of what the house runs. Measured on plo 2026-11-04 across the five closures its manifests name, through this code: 306 paths, 92 verified under a trusted key, 212 built on plo, 2 content-addressed, 0 on nothing. Three of the five are local builds at the top, so requiring a signature would refuse the house's workloads. `closure_local_builds: refuse` is the setting for a node whose builds are all signed.

It does not check an OCI image. `TameshiAttestationWebhook` has no caller and no registry producer: root 10 below.

## Modes

`runtime.native_security`:

| Value | Meaning |
|---|---|
| `enforce` | the default |
| `audit` | apply what is declared; a `ConfinementNotEnforced` event names what `enforce` would refuse, for bringing an existing node across |
| `off` | apply what is declared, silently |

## The node-local surfaces

The kubelet API (`/exec`, `/containerLogs`, `/pods`) needs a bearer token that is random per process and held only in memory, so the one door is the apiserver and its RBAC. `runtime.kubelet_auth: off` removes the gate. `/healthz` stays open.

The etcd facade shows every object, Secrets included, so it binds only when `runtime.etcd_listen_addr` names an address, and it lets in only a client certificate of the system's CA whose holder may read everything by RBAC. `runtime.etcd_clients: anyone` asks nobody, and then only a loopback address is accepted.

## A token and who it was made for

A ServiceAccount token names an account, and a pod's token names its pod. Every request asks the store whether both are still there with the uids they had, so a token stops working within a minute of either going. `runtime.token_holders` is `enforce` by default; `audit` lets the request pass and logs each case once, for bringing a running system across; `off` does not look. A member that is behind asks for the newest state before it refuses anybody. Every living namespace has a `default` account, made again if it is deleted. A token can be bound to a Pod only, and a request to bind one to another kind is refused by name.

## The guards somebody installs

Every create, update and delete is put to the admission webhooks installed in the cluster, whoever makes it: a client, or one of engenho's own controllers making a pod, under the name upstream's controller has (`system:serviceaccount:kube-system:replicaset-controller`).

| | |
|---|---|
| ✅ who answers | with a `caBundle`, only a server one of its authorities vouches for, by the name `<service>.<namespace>.svc`; public authorities do not count |
| ✅ where it is dialled | a ready endpoint of the Service, never its cluster IP, so it works where the kernel routes none |
| ✅ no answer | `failurePolicy: Fail` refuses the write with a 500 and says why; `Ignore` lets it go on and logs |
| ✅ order | the mutating ones, by name, then the validating ones over the object as it will be stored |
| ✅ a way out | the webhook configurations themselves are never put to a webhook |
| ✅ a part of an object | a status, a scale, an exec, an attach, a port-forward, an eviction and a token request, by a rule that names it: `pods/exec`, `*/scale` |
| ✅ a custom kind | a webhook whose rules name one version is asked about an object written in any, shown in the version it knows; `matchPolicy: Exact` turns that off |
| ✅ its `matchConditions` | read as upstream reads them; one with no answer refuses the request, or passes the webhook by under `failurePolicy: Ignore`. `authorizer`, `url` and `quantity` are not served, so an expression that uses one has no answer |
| ✅ a policy | a `ValidatingAdmissionPolicy` in force through a binding, judged here: its variables, its parameter object, its conditions; `Deny`, `Warn` and `Audit`. One whose expressions cannot be read is refused when it is written |
| ✅ a policy that changes | a `MutatingAdmissionPolicy`, in `v1beta1` as Kubernetes 1.34 serves it: an `ApplyConfiguration` merged as a server-side apply merges, or a `JSONPatch`. Asked before the webhooks, and not again about what they changed |
| ✅ a warning | what a webhook or a policy says beside its answer reaches whoever asked, as a `Warning` header |
| ⚪ not yet | a policy's `auditAnnotations`; `status.typeChecking` |
| ✅ a status engenho writes itself | what its kubelet, scheduler and controllers write is put to a rule that names it, `pods/status`, under the names upstream has for them. A refusal is tried again later. The first registration of a node, before anything can answer, is not |

`runtime.admission_webhooks` is `enforce` by default. `audit` asks each one as a dry run while the write goes on, and logs once each thing it would have refused or changed: read that log before enforcing on a system that ran without this. `off` asks none. `runtime.admission_policies` is the same choice about the policies.

## Whose turn it is

`runtime.requests_at_once` requests run at once on a member (600, upstream's sum). The seats are shared out by the cluster's `PriorityLevelConfiguration`s, and a `FlowSchema` says which level a request belongs to. A new cluster gets upstream's levels and schemas; one that is there already is left as it was set.

| | |
|---|---|
| ✅ a level that is full | its requests wait in lines dealt by caller, and the line that has had the least of the server goes next; or they are turned away, if the level says so |
| ✅ turned away | 429 with `Retry-After: 1`: no seat, a full line, or 15 seconds of waiting |
| ✅ lending | a level's idle seats are used by others, up to what it lends and what they may borrow |
| ✅ no seat taken | an exec, an attach, a port-forward, a proxy and a log; an open watch, once it has started |
| ✅ who is it | `X-Kubernetes-PF-FlowSchema-UID` and `X-Kubernetes-PF-PriorityLevel-UID` on each answer |
| ⚪ not yet | the `apiserver_flowcontrol_*` metrics |

`runtime.requests_at_once: 0` turns it off: every request runs at once.

## Room for large answers

A list costs what it shows, whoever asks, so nobody is exempt here, not even `system:masters`. Health checks, leases, single objects, short lists and a watch that follows from a revision never wait for this room.

| `runtime.` | default | |
|---|---|---|
| `lists_made_at_once` | half of the cores, at least 2 | how many large lists are made at once. Administrators have a quarter of the turns and everyone else the rest; idle turns are lent. `0`: no room, every list is made at once |
| `lists_held_mib` | 512 | what finished lists may take until they are read. One user holds no more than half, and a quarter is kept for administrators |
| `list_waits_seconds` | 15 | then a 429 with `Retry-After` |
| `list_idle_seconds` | 10 | a reader that takes nothing for so long loses its answer to who waits |
| `list_reads_seconds` | 60 | so does one that is not done; one that took nothing at all in so long always does |

| | |
|---|---|
| ✅ asked by many | the same question is answered once, for all who had asked before the store was read. Each was authorized by itself |
| ✅ a watch that begins with everything | its beginning is a list, and takes the same room |
| ✅ cut off | the connection ends with an error before its stated length: a list is never short in silence |

## What a namespace may hold

| | |
|---|---|
| ✅ `ResourceQuota` | a write past the share is refused with upstream's words, `exceeded quota: …`: pods, cpu, memory, storage, huge pages, extended resources, `count/<anything>`, and each scope |
| ✅ many at once | what a write takes is put into `status.used` before the write, at the revision that was read, so two who both see room for one do not both get it, whichever member they ask |
| ✅ a pod that names no amount | refused where a quota counts that amount, unless a `LimitRange` gives one |
| ✅ `LimitRange` | the amounts a container gets, and the least, the most and the ratio for a container, a pod and a claim |
| ✅ what comes back | a controller counts again; a lower count is written once the quota has been left alone for a second, since what was just set aside may not be stored yet |
| ⚪ not yet | a pod resized in place |

`runtime.namespace_limits` is the same choice again: `audit` leaves both alone and logs once what would have been refused.

engenho checks certificates with rustls, which refuses one marked as an authority when a server presents it as its own. Upstream takes it.

## API groups another server serves

An `APIService` gives a version of a group to a Service of the cluster. engenho authenticates and authorizes a request for it as any other, then sends it on.

| | |
|---|---|
| ✅ how it knows us | a client certificate from the front-proxy authority, which signs that one certificate and is not the cluster CA; `kube-system/extension-apiserver-authentication` publishes it |
| ✅ who asks | `X-Remote-User`, `-Group` and `-Extra-*`, written by engenho; the caller's own copies, its `Impersonate-*` headers and its credential are dropped |
| ✅ what is sent | the path that was authorized, written out again; a path that is not a resource is never sent, since discovery is open to anybody |
| ✅ our own groups | a version engenho serves itself, and `authentication.k8s.io` and `authorization.k8s.io`, cannot be given to another server |
| ✅ its questions | `TokenReview` answers whose a token is and at which audience; `system:auth-delegator` grants it |
| ⚠️ `insecureSkipTLSVerify` | takes whatever certificate the server shows, as upstream does |
| ✅ an exec | a connection that is taken over is carried both ways, and the token a browser offers as a WebSocket protocol is dropped |
| ✅ its schemas | shown in the OpenAPI documents; it cannot say anything about a kind engenho serves |

A version a custom kind also serves goes to the other server, as upstream does. `runtime.aggregation: off` sends nothing, and each `APIService` says so.

## Secrets at rest

`runtime.secrets_at_rest` is `encrypt` by default: a Secret is sealed in the state machine, the log and snapshots under `<dataDir>/store.keys/secrets-at-rest.key`, generated once per node and never regenerated. Back that file up, since nothing else opens the data. The first write of the store's image seals every Secret, and an older binary cannot read them, so going back means setting `off` and waiting for the log to purge. A LIST covering a Secret that cannot be read refuses rather than omits, and a sealed replay tail with a lost key blocks boot, by name, until the key is restored. Each node seals under its own key.

It does not cover a kubelet's Secret volumes on disk, or plaintext already in old log entries, snapshots and store versions until they are purged or compacted. The Raft wire is TLS-pinned over QUIC; the off-by-default NATS transport is unchecked. The fleet holds this `off` until each node's key has a backup: `pleme.nixos.engenhoNode.secretsAtRest`.

## The API's record

Every API request is recorded by default as a JSON-line `audit.k8s.io/v1` Event in `data_dir/audit/audit.log`, mode 0600, rotated at 64 MiB with 4 files kept. A denied request is recorded too. An Event has no body field, so no body or token can reach it; `engenho-apiserver/blue/audit/audit.b` decides the level. A full queue or a failed write loses that event, counts in `engenho_audit_events_total{result}` and warns, and never fails the request. `runtime.api_audit: off` configures it off. It does not yet record source addresses, and a handler that panics goes unrecorded.

## A workload that outlives its daemon

Under `runtime.native_workloads: outlive` a process enters its enclosure once, when it starts, and the next daemon adopts it. The record under `pods/native` keeps the verdict it entered under and a digest of its spec, never the spec, so no resolved Secret reaches that disk; the directory is `0700` and each record `0600`. A pod claims its process only when kakoi answers the same today: another mode, a tightened program or a changed node replaces it, and a refusal stops it. A command run into it joins the same enclosure under the same verdict. An adopted process whose pod has gone terminal or is being deleted is stopped, which is how a closure refused at the check ends one.

## What this does not do yet

- **By default a native pod has no network of its own.** `networking.native_pods: own` gives it one. Without that, a pod with the network effect, which is every pod with no access value, shares the host's network, so it can reach whatever listens on loopback. Each surface engenho itself listens on is gated above; a workload's own listener must authenticate.
- **Pathname sockets on a kernel below Landlock ABI 9 (7.1).** plo runs 6.12.93, ABI 6, so a host socket the pod's account may open stays reachable unless its directory is hidden. `kakoi::hidden_paths` hides engenho's, tailscale's, systemd's, udev's, dhcpcd's, dbus's and the nix daemon's; `/run/nscd` stays. On ABI 9 the domain reaches only sockets under its volumes and scratch. That half is built and has no kernel to run on yet.
- **A kernel below Landlock ABI 6** leaves abstract sockets and signals unscoped, and one with no Landlock leaves every file rule unheld. Each is a `ConfinementNotEnforced` event naming what is missing, never a refused pod.
- **A pod with no access** may run what it wrote to a volume or its scratch, since a chart's ConfigMap script and an init container's copied tool are real workloads. An access value closes that.
- **The seccomp list is a deny-list** with a ceiling, covering x86_64 and aarch64. seccomp(2) recommends an allow-list; moby's default profile is the base to start from.
- **macOS.** `runtime.native_seatbelt` holds a pod with the system's own sandbox: `declared` holds one that states its access, `every` holds them all, `off` is the default. It holds files, network, programs and signals, and a Mac that cannot hold a pod it must refuses it. It does not change the account, bound memory, separate shared memory, give a private `/tmp`, or hide that a path exists, and a command run into a pod is held alike but cannot signal the pod's own process. A pod that is not held gets no enclosure, and each pod gets a `ConfinementNotEnforced` event naming what is missing. `sandbox-exec` is deprecated, and Apple's own `container` tool runs one VM per container, so Linux workloads on a Mac belong in a VM.
- **A daemon that is not root** cannot enclose. On Linux the kernel still refuses a uid the pod declares that is not the daemon's.
- **Anonymous discovery** (`/api`) still answers; RBAC limits it to discovery.

## Measured against the baseline

Read 2026-11-04 from engenho's source, against Kubernetes Pod Security Standards, moby's seccomp profile, seccomp(2), landlock(7), Bottlerocket, RKE2 and Apple `container`. These are the open roots, in the order that removes the most risk for a native runner on a small fleet of first-party workloads.

| # | Root | Where it lands |
|---|---|---|
| 2 | Our own machines run with `audit`, not `enforce` | each node brought across, then the default raised |
| 4 | ✅ built, off by default (read 2027-01-02): a network per pod (`networking.native_pods: own`) and its policies in the kernel (`networking.policy: enforce`). By default `hostNetwork` is still true in effect, which fails even the Baseline standard | each node brought across, then the defaults raised |
| 10 | An OCI image a pod names is not verified; `TameshiAttestationWebhook` has no caller and no registry producer | a registry verifier behind `SignatureVerifier` |
| 11 | The CA runs to 2100, and a client leaf copied before rotation stays valid with nothing to revoke it, but for the certificate of a machine that left ([JOINING.md](JOINING.md)) | CA rollover and a revocation list |

Policy still written in Rust that belongs in blue: the hostPath permit, mount classification, always-allowed API paths and RBAC, audit levels, token clamping, image reference extraction, webhook matching, NetworkPolicy translation and control tiers. A second standard bidama already loads in an embedded program; a second private package needs `EmbeddedOver`, which the pinned `blue-lang-host` 0.0.125 lacks. `shisei`, `bougyo`, `kyohi` and `kousei` hold shapes to reuse.

Of little value for this threat model: gVisor, Kata and Firecracker for first-party code, mesh mTLS and SPIRE before a netns exists, and user namespaces before unique uids and a netns, since namespaced capabilities widen kernel surface.
