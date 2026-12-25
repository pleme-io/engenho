# engenho: the map

Rendered from `spec/shiyou` by `blue run spec/render.b`. Do not edit it: change the spec.

| 🟢 kept | ⚪ owed | 🔴 in the way today | ❓ for the operator |
|---|---|---|---|
| 14 | 49 | 11 | 0 |

```mermaid
flowchart LR
  ether["ether<br/>account, network, roles, the first machines, the image catalog"]
  image["image<br/>the NixOS floor and one engenho, with no name and no secret in it"]
  birth["birth<br/>who this machine is and which claim it answers"]
  cluster["cluster<br/>the committed history, claims, membership, the elastic machines"]
  release["release<br/>what runs on the host above the floor"]
  workload["workload<br/>pods, from a Nix closure or an OCI image"]
  ether --> image --> birth --> cluster --> release --> workload
```

- engenho is one binary; a second daemon is a fact about the world, never a need
- the Kubernetes API is the contract, and everything under it is ours
- blue decides from facts and reaches nothing; Rust gathers the facts and applies the verdict
- what changes who may act is committed by a quorum; what only tells travels on the fabric
- not seen is its own answer, never read as healthy, absent or zero
- every byte has a class, and every class has a way back
- a thing has one writer, and the writer stands outside it

## Owed

In building order. The name is the test that will hold it.

### boot: one engenho starts on EC2 from our image, and how long it took is known

- ⚪ **one module renders the image of every cloud and architecture**. The AMI, the raw disk and the qcow2 are one NixOS module, x86_64 first.
- ⚪ **an image holds no key no name and no store**. A thousand machines can start from one image and none is another.
- ⚪ **a machine says how long it took from launch to first pod**. Every later choice of source is made from this number, so it is measured first.

### join: a second machine joins with the binary we ship

- ⚪ **the shipped binary can join a cluster**. The mesh is in the binary we ship, not behind a feature.
- ⚪ **a machine joins without holding the cluster key**. A machine makes its own key and is admitted once, against one claim.
- ⚪ **every member holds the history and serves the API**. An elastic machine is a full peer from the moment it is admitted.
- ⚪ **a service account token is good on every node**. One signing key for the system, usable through any member.

### reach: pods on two machines are one cluster to each other

- ⚪ **a pod on one machine reaches a pod on another**. Each node has its own range of addresses, and the ranges are routed.
- ⚪ **a service name resolves on every node**. The cluster's DNS runs in the shipped binary.
- ⚪ **logs and exec work whichever node holds the pod**. The API finds the node, and the node knows it is the API asking.

### leave: machines come and go and nothing is lost

- ⚪ **a machine that leaves is drained first and forgotten after**. Its pods move, then its membership ends, then the machine does.
- ⚪ **a machine that vanishes gives its pods back**. Its pods are placed elsewhere, and it cannot come back and run them twice.
- ⚪ **three voters outlive any one of them**. A learner is made a voter when one is missing, and never by itself.
- ⚪ **any member can be elected a voter and none is named one**. Members are scored on what is seen of them; a short life counts against.
- ⚪ **a store comes back from its copy outside the cluster**. Losing every voter loses minutes, not the cluster.
- ⚪ **a rule of placement is obeyed or refused, never ignored**. Affinity and spread are judged, or the pod says they cannot be.
- ⚪ **a volume follows its pod to another machine**. Attach and detach are called, and one machine at a time holds a disk.

### breathe: the cluster buys and returns its own machines

- ⚪ **both clouds answer the same tests**. The simulated cloud and AWS are held to one contract.
- ⚪ **a second try at one claim buys one machine**. The claim is committed first, and its name is the token the cloud sees.
- ⚪ **a machine no claim explains is ended**. What the cloud lists and what is claimed are compared, both ways.
- ⚪ **need already answered buys nothing twice**. Machines on their way are counted before more are claimed.
- ⚪ **a ceiling stops buying and tells a person**. The last machine allowed is the last one bought.
- ⚪ **growing goes on without the mesh**. News lost is asked for again; only a lost majority stops a claim.
- ⚪ **a karpenter pool written elsewhere works here**. NodePool and NodeClaim are served in process and mean the same.
- ⚪ **breathe asks for machines here as it does on karpenter**. It mints NodeClaims already; it must need no word changed.
- ⚪ **with no spot to be had a pod waits and a person is told**. On-demand is off until somebody turns it on.
- ⚪ **a changed setting is one new generation and no restart**. Declared in git, held in memory, taken whole or refused whole.
- ⚪ **a setting tells what it will move before it moves it**. The machines and pods it reaches are listed, then it acts.
- ⚪ **a reclaimed machine leaves no gap in any service that can move**. The default of every pool: votes and leases go first, new pods are ready, then old ones end.
- ⚪ **room for moved pods is breathed out of the machines already here**. Breathe shrinks what is oversized in place, which is quicker than a new machine.
- ⚪ **a pod that cannot move without a gap says so before it is placed on spot**. One copy on one disk has a gap; the owner reads it at the start, not at the reclaim.

### warm: room is ready before it is needed

- ⚪ **room kept free covers what arrives while a machine comes**. The floor is sized from the measured time and the measured arrivals.
- ⚪ **a stocked machine wakes on the image its pool names**. Old stock is replaced while it sleeps.
- ⚪ **spare room outlives the largest machine that may be taken back**. Two minutes are less than a new machine takes, so the room must be there first.
- ⚪ **an auction in the background keeps the next offer ready**. Its own system, behind breathe's auction seam. Until it exists the cloud's own choice is taken.

### renew: a chart changes what machines are made of

- ⚪ **nothing writes a ring outside its own**. A chart can ask for another image; it can never edit a running floor.
- ⚪ **every ground a system can stand on starts and ends cleanly**. Given, tended and own are each raised and taken down on the simulated cloud.
- ⚪ **a system on its own ground cannot remove what it stands on**. To delete or replace the ground takes a hand from outside.
- ⚪ **a new image takes one machine before it takes the rest**. The first must be ready and stay ready; the image before it is kept.
- ⚪ **a spec edit rebuilds no daemon**. The spec is read by people and checks, so it is no input of the binary.

### border: clusters in two places use each other and need each other for nothing

- ⚪ **a system is known by an id made from its key and a type it declares**. Nobody hands out numbers, and the list of types is open.
- ⚪ **where a system ends is declared and never guessed**. Two systems may share a site, and one may span several.
- ⚪ **two systems are neighbours only when both say so**. Each names the other and knows it by its key.
- ⚪ **what a neighbour costs does not grow with how many systems there are**. A system holds its own neighbours and what they offer, never a list of every system, so there may be any number.
- ⚪ **a system tells its neighbour only what its policy lets out**. What is let in is chosen the same way, on the other side.
- ⚪ **a policy may name a type and a type nobody knows gets the default**. A new kind of system can join old ones that have never heard of it.
- ⚪ **news that has passed through a system is not believed there again**. News carries the path it took, so nothing goes round for ever.
- ⚪ **a silent neighbour is withdrawn and nothing inside stops**. No quorum ever spans a border.
- ⚪ **a pod reaches a service that a neighbour offers**. The offer is a name here and a path to there.

## In the way today

Read from the code. When the code changes, the check says so.

| 🔴 today | where | ended by |
|---|---|---|
| the shipped binary has no mesh, so it can only be a cluster of one | `engenho/Cargo.toml` | the shipped binary can join a cluster |
| joining needs the cluster's own private key | `engenho-runtime/src/membership.rs` | a machine joins without holding the cluster key |
| a node that joined is never made a voter | `engenho-runtime/src` | three voters outlive any one of them |
| a node that left stays a member | `engenho-store/src` | a machine that leaves is drained first and forgotten after |
| pods on a node that died stay bound to it | `engenho-runtime/src` | a machine that vanishes gives its pods back |
| no node has its own range of pod addresses | `engenho-runtime/src` | a pod on one machine reaches a pod on another |
| a native pod says its address is loopback | `engenho-kubelet/src/native_backend.rs` | a pod on one machine reaches a pod on another |
| the scheduler ignores affinity and spread, and says nothing | `engenho-scheduler/src/filter.rs` | a rule of placement is obeyed or refused, never ignored |
| a node cannot say which cloud machine it is | `engenho-runtime/src` | a machine joins without holding the cluster key |
| a volume is never attached to a machine | `engenho-runtime/src` | a volume follows its pod to another machine |
| nothing here asks a cloud for a machine | `engenho-runtime/src` | a second try at one claim buys one machine |

## Decided

By the operator, 2026-12-25.

- a machine is an equal member of its system; systems gossip at their borders
- engenho may ask any cloud for what it needs, directly
- spot alone is the default; an auction in the background comes later, as its own system
- Karpenter's kinds are the face, and we add to them where we want more
- a system may own the network around it, or live in one that others own
- the rules of growing are blue inside engenho, set in memory by what git declares
- a machine being taken back is left without downtime, by default, with breathe
- where a system ends is declared, not fixed; a system joins any number of others, each with its own id and type

## Rings

One writer each, never from further in. An inner ring asks; it does not write outward.

| ring | written by | changed by asking for |
|---|---|---|
| ether | whoever the system's ground names, through declared infrastructure | a commit that the ground's owner applies |
| image | the image build, from one Nix module | a pool names another image; machines are replaced, never edited |
| birth | the cloud, once, when the machine starts | a new machine |
| cluster | the elected voters, through one leader | a write to the API |
| release | a node release object, applied by the node itself | a chart that names the release |
| workload | Helm and git | nothing; it is the innermost |

## Systems

Every machine in a system is an equal member. Systems gossip only at their borders.

```mermaid
flowchart LR
  subgraph one["one system, type region"]
    a((member)) --- b((member)) --- c((speaker)) --- a
  end
  subgraph two["another system, type site"]
    d((speaker)) --- e((member)) --- f((member)) --- d
  end
  subgraph more["any number more, of any type"]
    g((speaker))
  end
  c <-. gossip at the border .-> d
  c <-.-> g
  d <-.-> g
```

|  | is | members | decides | never |
|---|---|---|---|---|
| border | where two systems that agreed to be neighbours meet | speakers, elected on each side, so any member can be one | nothing; each side tells, and the other chooses what to believe | a vote, a private key or a secret, or a limit on how many neighbours there are |
| inside | the machines that share one history, wherever its owner draws the edge | equal: each holds the history, serves the API and may be elected to anything | a majority of the voters its members elect | a machine that is less than the others because of where it was bought, or an edge engenho guessed |

## Who a system is

Its owner declares where it ends. It says these to each neighbour.

|  | is | changes |
|---|---|---|
| id | a number made from the system's own public key, so nobody hands numbers out and two never meet | never; a system with another key is another system |
| name | what people call it | freely; nothing is decided by it |
| type | a declared word for what kind of system it is, such as site, region, tenant, edge or lab; the list is open | by a commit; a policy may match on it, and a type a neighbour does not know gets that neighbour's default |

## Grounds

Who owns the network a system stands on. All three are valid.

| ground | is | applied by | engenho may | starts | ends |
|---|---|---|---|---|---|
| given | somebody else owns the network, and we are guests in it | their own tools | read it, and start machines where it is told to | the names of the network and the role are handed in | its machines are ended; the ground is not ours to end |
| tended | a neighbouring system owns it for us | pangea-operator on the neighbour | ask by commit; the neighbour applies | the neighbour makes the ground, then the first machines | the neighbour ends both |
| own | the system controls the network around itself | pangea-operator inside it | add and change; to remove or replace takes a hand outside | a seed makes the ground and the first machines, then the system adopts both by import, with nothing to change as the proof | it is handed back to a seed or a neighbour first |

## The image

one NixOS module; every format is a rendering of it

| formats | architectures | first | holds | never holds |
|---|---|---|---|---|
| ami, raw disk, qcow2 | x86_64-linux, aarch64-linux | x86_64-linux | a kernel and a floor; one engenho; the closures most pods need, so a first pod waits for no download | a cluster key; a node name; a store: /var/lib/engenho is empty until the first boot |

## Joining

A machine proves which claim it answers.

| proof | is | stops |
|---|---|---|
| token | a secret for one claim, good once and for minutes | a machine nobody asked for |
| cloud | a request signed by the machine's own cloud role, checked by the cloud | a stolen token used from another machine |
| measured | the machine's security chip states which image it booted | the right machine running the wrong image |

## How state moves

Only the quorum may stop a decision. Every other loss only slows things.

| carrier | is | carries | if it is lost |
|---|---|---|---|
| quorum | raft among the voters the members elect | Declared, ConsensusMetadata, IdentityAndSecrets | no new decision until a majority is back; pods run on |
| mesh | QUIC gossip inside the one binary | Observed, Derived, Ephemeral | growing slows to asking again; it never stops |
| border | gossip between neighbouring systems, through their speakers | Observed, Derived | the neighbour's offers are withdrawn; nothing inside stops |
| content | closures and images by hash, from any peer that has them | Content | the cloud's store or a cache is asked instead |
| disk | a volume, held by one machine at a time | WorkloadData | the pod waits for its volume, or for the copy of it |
| outer | NATS, Vector and change capture, delivered by Helm, off until asked for | Observed, Derived | nothing inside the cluster notices |

## The life of a machine

Every state has a time limit and a way out. The limits are first settings, not measurements.

```mermaid
stateDiagram-v2
  [*] --> wanted
  wanted --> asked
  wanted --> gone
  asked --> born
  asked --> lost
  born --> admitted
  born --> stocked
  born --> lost
  stocked --> waking
  stocked --> leaving
  waking --> admitted
  waking --> lost
  admitted --> ready
  admitted --> lost
  ready --> draining
  ready --> lost
  draining --> leaving
  draining --> lost
  lost --> ready
  lost --> leaving
  leaving --> gone
  gone --> [*]
```

| state | means | within | then |
|---|---|---|---|
| wanted | a claim is committed; nothing is bought | 30s | gone |
| asked | the cloud was asked, with the claim's own name as the token | 2m | lost |
| born | the cloud named a machine; it has not spoken yet | 5m | lost |
| stocked | booted once, then stopped, waiting to be needed | 7d | leaving |
| waking | started again from stock | 2m | lost |
| admitted | it proved its claim and is a node, and takes no pods yet | 2m | lost |
| ready | it takes pods, until its image is too old to keep | 14d | draining |
| draining | no new pods; the old ones move under their budgets | 15m | leaving |
| lost | nothing is heard; the cloud is asked what is true | 2m | leaving |
| leaving | pods given back, membership removed, the machine ended | 5m | gone |
| gone | the cloud says it no longer exists | for good |  |

## What asks for a machine

Seven causes, one solver.

| trigger | hears | does |
|---|---|---|
| waiting | pods no node can take | claims what would hold them, packed together, not one by one |
| trend | use climbing towards the limit | claims before a pod has to wait |
| clock | a schedule a person wrote | raises the floor for a known hour |
| buffer | room asked to be kept free | keeps that room, and refills it when it is used |
| notice | the cloud taking a machine back, or saying that it soon may | moves its pods with no gap: room first, the new pod ready, then the old one ended |
| drift | a machine on an older image than its pool names | replaces a few at a time, the first one alone |
| idle | a machine whose pods fit elsewhere | drains it, after waiting longer than a machine takes to come |

## Where room comes from

The cheapest that is ready in time wins. ⚠️ is a guess, 📏 a measurement.

| source | is | ready in | costs while waiting | on |
|---|---|---|---|---|
| room | free space on a machine already here | ⚠️ 1s | a whole machine | ✅ |
| stocked | machines booted once and stopped, disks warm | ⚠️ 30s | the disk | ✅ |
| asleep | machines stopped with their memory saved | ⚠️ 30s | the disk and the saved memory | ➖ |
| reserved | capacity already paid for | ⚠️ 60s | the whole price, used or not | ✅ |
| spot | spare capacity, cheap, taken back at two minutes' notice | ⚠️ 60s | nothing | ✅ |
| on_demand | the full price, kept as long as wanted | ⚠️ 60s | nothing | ➖ |

## Settings

Declared in git, held in memory. Each names everything a change is felt in.

| setting | says | starts as | moves |
|---|---|---|---|
| buying | which sources may be used | spot | spot, reserved, on_demand, asked |
| ceiling | the most a pool may hold | none: a pool without one buys nothing | waiting, trend, asked |
| band | grow at, shrink at, aim at | 85, 70, 80 | trend, idle, asked, draining |
| room | how much is kept free | 0 | buffer, room, stocked, asked |
| stock | how many machines sleep ready | 0 | buffer, stocked, waking, leaving |
| age | how old a machine may grow | 14d | drift, ready, draining |
| pace | how many machines may change at once | 1, then a tenth | drift, notice, idle, draining |
| patience | how long a pod waits before a dearer source that is on | 2m | waiting, asked |

## Laws of growing

In the order they win.

- a machine is claimed in the committed history before it is bought
- a machine no claim explains is ended, and a claim no machine answers is asked again
- no pool passes its ceiling; a ceiling reached is told to a person
- only a source that is on is bought from; spot alone is on until a person says more
- a pod that no source can hold waits, and a person is told; it is never paid for in silence
- a machine to be taken back is left with no gap: the new pod is ready before the old one ends
- the cheapest source that is ready within the pool's wait is taken
- need younger than a machine takes to come may already be answered; it buys nothing twice
- a pool grows at 85 percent of use, shrinks at 70, and aims at 80
- one solver sees the whole cluster; two never pack the same pods
- the scaler never waits for a machine it must create in order to run
- a new rule only tells what it would do until its telling is right

## What a cloud must answer

Built in this order: simulated, aws.

| verb | means |
|---|---|
| events | notices of machines being taken back; a hint, never the truth |
| evidence | check a machine's proof of who it is |
| launch | one attempt for one claim; the same claim twice is one machine |
| list | every machine that carries this cluster's name, with its claim |
| offers | which machines can be had, where, at what price |
| start | wake a stopped machine |
| stop | stop one and keep its disk |
| terminate | end one; ending twice is no error |

## What a person writes

Kinds the world knows.

| kind | from | says |
|---|---|---|
| NodePool | Karpenter | what may be bought, and how much |
| NodeClaim | Karpenter | one machine, wanted or here |
| CapacityBuffer | Kubernetes autoscaling | room to keep free |
| NodeClass | engenho | which image, network and proof a cloud's machines start with |

## Kept

Each is held by a test of the same name.

| layer | 🟢 promise |
|---|---|
| truth | A write that changes nothing makes no history. |
| truth | Every stored kind says how it comes back after a loss. |
| truth | A second node can join, follow and write through the leader, in a build that has the mesh. |
| truth | A build with no mesh says so instead of running alone in silence. |
| judgement | One copy of each cluster loop acts at a time. |
| judgement | A pod no node can take says so, in the condition a scaler reads. |
| judgement | A cordoned node takes no new pod, and the reason is the true one. |
| judgement | What a pod needs is read from its image, never written by hand. |
| judgement | A silent node is told as unknown, once, where everyone can see it. |
| faces | A disruption budget stops an eviction and is named in the refusal. |
| faces | Secrets are sealed on disk and still readable after a restart. |
| hands | The daemon can be replaced while its pods run on, where a node asks for that. |
| hands | A closure that cannot be had is named, never waited for in silence. |
| whole | What ships is known by name, and drafts stay out of it. |

## Layers

A crate may use its own layer and the ones it hears.

| layer | gives | crates | hears |
|---|---|---|---|
| ground | kinds, wire formats, content addresses and the blue engine, as plain values | engenho-types, engenho-substrate, engenho-substrate-core, engenho-kube-proto, engenho-control-types, engenho-serve, engenho-blue |  |
| settings | what a node was told to be, typed and checked before anything opens | engenho-config, engenho-cluster-config, engenho-cluster-config-render | ground |
| truth | one ordered history of every object, and how nodes agree on it | engenho-store, engenho-etcd, engenho-teia, engenho-revoada | ground, settings |
| seams | the contracts others plug into: network, volumes, units, a client | engenho-cni, engenho-csi, engenho-unit, engenho-kube-client | ground |
| judgement | what should happen next: placement, reconciliation, git | engenho-scheduler, engenho-controllers, engenho-gitops | ground, settings, truth, seams |
| hands | pods running on this machine | engenho-kubelet | ground, settings, truth, seams, judgement |
| faces | every way to ask: the Kubernetes API, the control API, MCP | engenho-apiserver, engenho-control-server, engenho-control-client, engenho-mcp | ground, settings, truth, seams, judgement |
| whole | the daemon: every part constructed, started, watched and stopped | engenho-runtime, engenho | ground, settings, truth, seams, judgement, hands, faces |
| bench | oracles, generators and drafts that ship in no daemon | engenho-diff, engenho-oracle, engenho-kube-codegen, engenho-substrate-props, engenho-substrate-incubator, engenho-sui-typescape, engenho-fonte, engenho-fonte-cli | ground, settings, truth, seams, judgement, hands, faces, whole |

## Documents

How far to believe each one.

| document | it | about |
|---|---|---|
| [CLAUDE.md](../CLAUDE.md) | says what the code does | how to build, test and change engenho |
| [M0-ROADMAP.md](../M0-ROADMAP.md) | says what was measured on its day | the first road to one node, from June |
| [M0.1-PLAN.md](../M0.1-PLAN.md) | says what was measured on its day | the first single node, step by step |
| [README.md](../README.md) | states a wish as a fact in places | the front page; its contract table is dated row by row |
| [docs/API-SURFACE.md](../docs/API-SURFACE.md) | says what is wanted | more faces from one model |
| [docs/CI-PIPELINE.md](../docs/CI-PIPELINE.md) | says what the code does | what runs on a push and on a tag |
| [docs/CNI-CSI-PROGRAMME.md](../docs/CNI-CSI-PROGRAMME.md) | says what was measured on its day | both plugin contracts built; attaching a pod or a volume is not called |
| [docs/CONSISTENCY-FABRIC.md](../docs/CONSISTENCY-FABRIC.md) | says what is wanted | a tier for each resource; only the strong one runs |
| [docs/CONTROL-PLANE.md](../docs/CONTROL-PLANE.md) | says what the code does | managing the daemon itself |
| [docs/DISTRIBUTED.md](../docs/DISTRIBUTED.md) | says what is wanted | revoada: roles that move; linked by no shipped binary |
| [docs/ENGENHO-LOCAL-FAST-BRINGUP.md](../docs/ENGENHO-LOCAL-FAST-BRINGUP.md) | says what was measured on its day | why an early local cluster was slow to start |
| [docs/EVERY-NODE-ONE-CLUSTER.md](../docs/EVERY-NODE-ONE-CLUSTER.md) | says what is wanted | one cluster of every node; the mesh and the learner's join are built behind a feature |
| [docs/FABRIC.md](../docs/FABRIC.md) | is fenced off | NATS as engenho's own fabric, decided against |
| [docs/FLEET-DESIGN.md](../docs/FLEET-DESIGN.md) | says what is wanted | classes of state, leased roles, placement, and the node as a release |
| [docs/IMPROVEMENT-DELTA.md](../docs/IMPROVEMENT-DELTA.md) | says what was measured on its day | what changed against the plan |
| [docs/IMPROVEMENT-PLAN.md](../docs/IMPROVEMENT-PLAN.md) | says what was measured on its day | defects by class at one commit, and the order to end them |
| [docs/K9S-CONFORMANCE.md](../docs/K9S-CONFORMANCE.md) | says what the code does | what k9s asks and what answers |
| [docs/LEAN.md](../docs/LEAN.md) | says what is wanted | what engenho owns and what it composes |
| [docs/LOCAL-BRINGUP.md](../docs/LOCAL-BRINGUP.md) | says what the code does | one node on this machine |
| [docs/M0-ROADMAP.md](../docs/M0-ROADMAP.md) | says what was measured on its day | the kinds, generated |
| [docs/MANY-FACES.md](../docs/MANY-FACES.md) | says what is wanted | one truth under several APIs |
| [docs/NATIVE-GITOPS.md](../docs/NATIVE-GITOPS.md) | says what the code does | the Flux kinds served, and which are reconciled |
| [docs/PITR-READINESS.md](../docs/PITR-READINESS.md) | says what was measured on its day | what a database restore needs of engenho |
| [docs/QUALIFICATION.md](../docs/QUALIFICATION.md) | says what the code does | the gaps found by running real manifests |
| [docs/RECOVERABLE-STATE.md](../docs/RECOVERABLE-STATE.md) | says what is wanted | votes, fencing, and what comes back |
| [docs/RESILIENCE.md](../docs/RESILIENCE.md) | says what is wanted | formations that survive losses; typed in a crate no daemon links |
| [docs/SECURITY.md](../docs/SECURITY.md) | says what the code does | what a pod gets by saying nothing |
| [docs/STATE-MACHINES.md](../docs/STATE-MACHINES.md) | says what the code does | each machine and its source |
| [docs/STRATEGY.md](../docs/STRATEGY.md) | says what is wanted | one truth, many faces, attested bits |
| [docs/TESTING-A-RUNTIME.md](../docs/TESTING-A-RUNTIME.md) | says what the code does | how a container runtime is proven |
| [docs/TYPESCAPE.md](../docs/TYPESCAPE.md) | says what the code does | the typed universe, by source |
| [docs/WHY-ENGENHO.md](../docs/WHY-ENGENHO.md) | says what the code does | the case for it |
