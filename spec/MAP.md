# engenho: the map

Rendered from `spec/shiyou` by `blue run spec/render.b`. Do not edit it: change the spec.

| 🟢 kept | ⚪ owed | 🔴 in the way today | ❓ for the operator |
|---|---|---|---|
| 150 | 98 | 4 | 2 |

```mermaid
flowchart LR
  ether["ether<br/>account, network, roles, the first machines, the image catalog"]
  image["image<br/>the NixOS floor and one engenho, with no name and no secret in it"]
  birth["birth<br/>who this machine is and which claim it answers"]
  system["system<br/>the committed history, claims, membership, the elastic machines"]
  release["release<br/>what runs on the host above the floor"]
  workload["workload<br/>pods, from a Nix closure or an OCI image"]
  ether --> image --> birth --> system --> release --> workload
```

- engenho is one binary; a second daemon is a fact about the world, never a need
- the Kubernetes API is the contract, and everything under it is ours
- blue decides from facts and reaches nothing; Rust gathers the facts and applies the verdict
- what changes who may act is committed by a quorum; what only tells travels on the fabric
- what can be merged later is told, told again and compared until all agree; only what cannot be merged waits for one order
- not seen is its own answer, never read as healthy, absent or zero
- every byte has a class, and every class has a way back
- a thing has one writer, and the writer stands outside it
- what engenho can do is a setting that a chart can turn; a new one starts where nothing changes

## The plan

Everything owed, in the order it is built. A wave ends when a person can see it. A real cloud is last, and a person is asked again before it.

|  | wave | owes | gives | tried on | what you see at the end |
|---|---|---|---|---|---|
| ⚪ | raise | 0 | one declaration raises a namespace and takes it down | one engenho | the maker is killed at every step, and at the end nothing is left |
| ⚪ | close | 0 | a pod reaches what it declared and nothing else | two engenhos in virtual machines | a packet that is not allowed does not arrive, on one machine and between two |
| ⚪ | bus | 18 | systems hear each other | several systems in virtual machines | every road between them is cut in turn, and all of them agree again |
| ⚪ | split | 5 | one system writes faster than one log allows | engenhos in virtual machines | writes rise with the voters, and a control plane we did not write runs on it |
| ⚪ | span | 29 | many systems answer as one, and change shape while they serve | many systems in virtual machines | a namespace moves, a system splits and two become one, and no change is lost |
| ⚪ | airgap | 5 | an environment is closed, proven closed, and told when it is not | the same builder | a road is opened on purpose in every way we know, and each one is told |
| ⚪ | beside | 4 | a whole engenho system is raised in a machine of its own | a builder that runs a machine inside a machine | it says who it is, how long it took to its first pod, and is gone |
| ⚪ | rehearse | 11 | the whole way to a cloud and back, on the simulated one | the simulated cloud | every step is cut once, and the cloud is empty after each |
| ⚪ | grow | 19 | a system buys, warms and renews its own machines | the simulated cloud | a day of load is played, and no pod waits longer than its pool allows |
| ⚪ | store | 4 | a store that is judged by others, holds more than memory, and comes back | engenhos in virtual machines | a judge we did not write finds nothing lost, and a system is made again from git and one key |
| ⚪ | together | 3 | machines join by any member, and a Mac holds its pods | engenhos in virtual machines, and a Mac | a large system costs its leader no more than a small one |
| 🔴 | real | 0 | one engenho starts in our own account, and is gone at its time | a real cloud, by a person's word for that run | the answers to what only a real cloud knows |

## What only a person decides

No other work waits for it: the last column holds until they answer.

| about | when | until then |
|---|---|---|
| the first machine in a real cloud, and each run after it | every wave before it is done | the simulated cloud answers |
| who holds the key that opens the sealed copies of a system | a person wants their own system sealed | the setting is off, and the tests make keys of their own |
| a switch that takes a system away from the people who use it | told before it, and not waited for | it runs first where nobody notices, and several changes share one switch |

## Before the first real machine

All of these, in this order.

- every wave before it is done, and main says so
- the run is written down: its place, its most, its end, and what it will answer
- the rule that ends it was tried on the simulated cloud with everything else gone
- the account is our own, and is looked at before and after
- a person says yes to that run; a yes is used up by it

## What only a real cloud can answer

Nothing else is left for it.

- how long it takes from launch to the first pod
- whether the cloud answers as the simulated one does, in its refusals too
- whether its rules close the network as we read them
- whether a machine ends at its time with its maker gone
- whether the proof a machine gives of its birth is what we expect

## Words

Each has one meaning. An object is what is true, a hold is who may change it, a stream is how others learn of it.

| word | is | Kubernetes says | not |
|---|---|---|---|
| engenho | one machine that runs the software | Node | peer |
| system | engenhos that share one history | a cluster | cluster |
| object | one named thing: what is asked of it, and what is seen of it | an object, its spec and status |  |
| class | how much would be lost with a part of an object, which decides how it travels | none |  |
| hold | one thing, its one holder, and a number that rises each time it is given | a Lease, and leaseTransitions | epoch, fence, speaker, leadership |
| stream | all of something once, then each change, then a mark now and then | list, watch and bookmark | dispatch |
| history | every write of one system in one line of numbers; it is what Kubernetes takes for etcd, and it ends at the edge | etcd | federation |
| gossip | what engenhos of one system say of themselves and pass on; it has no number and is never an object | none | fabric |
| news | a stream from one system to its neighbour, told by its maker and never passed on | none |  |
| tie | the life of two that know each other: an engenho and its system, or two systems | none | border, peering, session, association |
| proof | the other's signed answer to a question we asked; it is worth less every second, and nothing after its time | none | heartbeat |
| name | what one system calls another; it means nothing anywhere else | none |  |
| edge | what a system declares about who and what may be in it | none | boundary |
| duty | work that is held, so it is done by as many as it needs and no more | leader election | role |
| environment | something whole that is raised from one declaration, used, and taken down | none | sandbox |
| road | a way a packet or a question for a name can take between the inside and the outside; it is open or shut | what a NetworkPolicy allows |  |
| gap | a time in which a service does not answer; never an airgap | downtime |  |
| airgap | no road between an environment and the outside, proven before it is used and tried for as long as it lives; its parts are roads, open or shut | NetworkPolicy, with nothing that proves it | open gap, gap opened, gap that opened, gap was opened, disturbed gap, gap is disturbed, gap holds |

## Where our words end

A word has one meaning inside an edge. What crosses it is translated in one named place.

| from outside | theirs wins | held side by side in |
|---|---|---|
| Kubernetes | always, for a kind, a field or a state somebody else reads | the column `kubernetes` of the glossary |
| a contract of the world: CNI, CSI, CRI, OCI, etcd | inside the crate that speaks it, and no further | that crate |
| a vendor whose files engenho writes, such as Cilium, Traefik or nginx | in the file, never in the type that asks for it | `engenho-types/src/emission.rs` |
| whoever runs on engenho | never: what they call a thing is theirs, like the name one system gives another | their own repository |

| one word in two parts | means in both |
|---|---|
| cloud | somebody else's machines, asked for over their API |
| ends | where the life of a thing stops, as a state or as a time |
| faces | what others see of engenho: an API, or the kinds written in it |
| hands | what does the work, where the brain only decides |
| inception | how the first system starts from nothing |
| machine | one computer that can be started and ended, real or virtual |
| name | what a thing is called |
| record | what was seen, chained by hash and signed |

| types with the same cases | stand | because |
|---|---|---|
| AdmissionWebhooks, Asks, HolderCheck, NativeSecurity, TokenHolders | 🔴 one name owed | how hard a rule is held: off, audit, enforce |
| CaBound, CaFact, CertFact, FileFact | 🔴 one name owed | what was found on disk: there, not there, not readable |
| FakeIngressEvent, FakeNpEvent, FakeRouterEvent | 🔴 one name owed | what a backend in a test was told |
| HttpMethod, HttpMethod | 🔴 one name owed | an HTTP method |
| Verb, Verb | 🔴 one name owed | what is done to an object over the API |
| Subresource, Subresource | 🔴 one name owed | a subresource of the API |
| CrdScope, Scope | 🔴 one name owed | whether a kind lives in a namespace |
| CiliumDirection, Direction | 🔴 one name owed | into a pod or out of it |
| BindSource, BoundSource | 🔴 one name owed | what a mount is made from |
| TaskStop, TaskStop | 🔴 one name owed | how a task of ours ended |
| ConsistencyTier, ConsistencyTierKind | ✅ setting | how a write travels |
| NewestReads, NewestReads | ✅ setting | who answers for the newest |
| FailureReasons, HealthReasons | ✅ setting | whether a reason is told |
| BatchProtobuf, BatchProtobuf | ✅ setting | whether it is served |
| CustomResourceSchema, Enforcement | ✅ setting | how a schema is held |
| StoreShape, StoreShape | ✅ setting | how the store lies on disk |
| KeptClass, LightClass | ✅ setting | what is written lightly |
| NativeWorkloads, WorkloadLifetime | ✅ setting | whether a pod outlives us |
| DeletionGeneration, DeletionGeneration | ✅ setting | what a deletion counts |
| Collects, OwnerCollection | ✅ setting | whose orphans are collected |
| Patch, PatchBody, PatchType | ✅ apart | a patch, its body and its media type |
| Endpoint, Peer | ✅ apart | where one calls, and who is calling |
| IngressError, RouterError | ✅ apart | two backends that can refuse |
| FailureClass, RetryClass | ✅ apart | why it failed, and what follows |
| ChangeKind, TxnOp | ✅ apart | what happened, and what is asked |
| Verificacao, VerificacaoKind | ✅ apart | a check, and its name alone |

## Systems

Inside one there is one history. Between two there is only a tie.

```mermaid
flowchart LR
  subgraph one["one system: one history"]
    a((seat)) --- b((seat)) --- c((seat)) --- a
    a -.-> f((follows))
    f -.-> g((follows))
  end
  subgraph two["another system: its own history"]
    d((the one seat))
  end
  subgraph three["and another, for ever"]
    e((the one seat))
  end
  one <-- "a tie: each names the other" --> two
  two <-- "a tie" --> three
  one -. "no tie: found by a walk of names" .-> three
```

|  | is | changes |
|---|---|---|
| id | a number made from the system's founding key, so nobody hands numbers out and two never meet | never; a system with another founding key is another system |
| key | what it signs with; a hold, given by the founding key | when it is given anew; the older number is then refused |
| type | a declared word for what kind of system it is, such as site, region, tenant, edge or lab; the list is open | by a commit; a policy may match on it, and a type a neighbour does not know gets that neighbour's default |
| name | what a neighbour calls it, chosen by that neighbour | whenever that neighbour likes; nobody else notices |

## Inside a system

Every engenho carries every part. How many do a duty at once is all that differs.

| duty | does | done by | layer |
|---|---|---|---|
| follow | keeps the whole history, taken from any member that has it | every engenho | truth |
| serve | answers the API | every engenho | faces |
| run | runs the pods it holds, and says what it sees | every engenho | hands |
| gossip | says how it is, and passes on what others say | every engenho | truth |
| vote | agrees to a write before it counts | one, three or five | truth |
| order | puts writes in their order | one | truth |
| place | gives each pod to an engenho | one | judgement |
| reconcile | makes what is seen like what is asked; one hold for each kind | one for each kind | judgement |
| size | claims engenhos and lets them go | one | judgement |
| meet | keeps the tie to one neighbour and its gate | one for each neighbour | truth |

## What is held

One rule for all: whoever is asked to act refuses a number lower than it has seen.

| what | holder | given by | until | when the holder is quiet |
|---|---|---|---|---|
| a seat, which is one vote | engenho | the voters | given back | with three seats or more another engenho gets it; with one, a person must say so |
| the order of all writes | engenho | the voters | a majority stops hearing it | the voters choose another |
| a duty | engenho | the system | 15s | any other engenho takes it |
| a place in the system | engenho | the system | its certificate runs out | its tie goes quiet, then closes |
| a pod | engenho | the duty that places | the pod ends | a new pod is placed; one with a volume or a fixed name waits until its machine is known to be gone or shut out |
| a volume | engenho | the duty that attaches | its pod ends | the cloud takes it from the old machine first, or it waits |
| an address | object | the system | the object ends | it is kept |
| a machine that was asked for | claim | the system | the claim ends | the cloud is asked what is true |
| a namespace, which is its home | system | the system that holds it | it is handed over | a person gives it to another, from the copy, once the old home is ended or shut out |
| the use of an offer | neighbour | the system that offers it | its notice has passed | the use runs out its notice, then ends |
| the signing key | system | the founding key | given anew | a person gives a new one |

## Where the one etcd ends

What has a version number is in the history of one system. What has none is gossip, and it ends at the same edge.

```mermaid
flowchart LR
  subgraph here["one system"]
    subgraph etcd["the history: looks like one etcd"]
      kept["kept: on most seats' disks"] --- light["light: numbered in memory"]
    end
    gossip(["gossip: no number, decides nothing"])
    gossip -. "a duty may look, then writes" .-> etcd
  end
  subgraph there["a neighbour: its own history, its own gossip"]
    offer["offers: whose, and how old"]
  end
  etcd -- "news, told by its maker" --> offer
  there -- "a call, answered by the home" --> here
```

|  | is | in the history | between | promises | is never |
|---|---|---|---|---|---|
| kept | a write that most seats have on disk | ✅ | engenhos | everyone sees it in one order, and with three seats it outlives any one of them | said to be done before that |
| light | a write the orderer numbered in memory, under a ceiling the seats kept | ✅ | engenhos | the same line of numbers and the same watch; no number goes back | a promise that it outlives the orderer: it is seen again and told again |
| gossip | what an engenho says of itself, passed on by any other | ➖ | engenhos | it reaches everyone that can be reached, in time | an object, a number, or enough to take a hold from anyone |
| news | what a system tells its neighbour | ➖ | systems | whose it is, which number it has there, and how old it is | an order against what is ours, or a word from a third |
| call | a question to the system that is the home of what is asked | ➖ | systems | what that system would tell anyone who asked it there | an answer made up here when nobody answered |

## A tie

One life, for an engenho and its system and for two systems. Each side keeps its own view.

```mermaid
stateDiagram-v2
  [*] --> apart
  apart --> proving
  proving --> open
  proving --> apart
  open --> quiet
  open --> closing
  quiet --> open
  quiet --> closing
  closing --> apart
```

| state | means | within | then | an engenho | a neighbour |
|---|---|---|---|---|---|
| apart | nothing is shared; why is told, and an old number is refused | for good |  | in no system; its store is emptied once the system let it go, or a person says so, and never for silence | we may have named it, but it has not named us, or its shapes do not fit |
| proving | each shows its key, and what it can read | 30m | apart | it shows its key and one claim, is given a certificate, and takes the history; it answers nothing | its id, key and shapes are compared with what we declared |
| open | proven, and proven again on a beat; each gives what it promised | 3m since the last proof | quiet | a member, equal to every other | a neighbour: each asks the other anew every minute, tells its offers, and uses what it was given |
| quiet | no fresh proof; what was given stays, marked old | 5m | closing | only the system closes this tie, and only while most seats are heard; cut off, an engenho keeps its store, seat and pods, and takes no new work | its offers stay, marked old |
| closing | what was given is taken back in order | 15m, or the longest notice that was given | apart | its seat and duties go to others, then its pods, then its place | nothing new starts; uses run out their notice, and its offers go. A release is kept and told until it is answered, even when the tie is apart |

## How two systems meet, and stay met

A tie is proven once to begin and proven again for as long as it lasts. Without a fresh proof it wears away by itself.

```mermaid
sequenceDiagram
  participant one
  participant two
  Note over one,two: each has named the other by its founding key
  one->>two: who I am, what I read, question A
  two->>one: who I am, what I read, question B, answer to A
  Note over one: the terms fit and A is answered: open
  one->>two: answer to B, question C
  Note over two: open
  loop every minute
    one->>two: answer, and a new question
    two->>one: answer, and a new question
  end
  Note over one,two: no fresh answer: quiet, closing, apart, each side by its own clock
```

| step | does | proves | when it fails | held by |
|---|---|---|---|---|
| name | each declares the other by its founding key, told by the people who run it | both want it | apart: one that is not named is not answered | two systems are neighbours only when both say so |
| greet | each says its id, the key it signs with, what it can read, what it lets out and in, and a question; all of it signed for this one reader | who speaks, and to whom | apart: a word that is changed, old or for another is refused | a system changes its signing key and keeps its id, two systems are neighbours only when both say so |
| agree | each works out the terms from both words by one rule, so nobody decides for the other | the two can work together | apart, and the one refused is told why | a hello that does not fit is refused with its reason |
| prove | each answers the other's question | it holds its key, names us, and is alive now | proving, then apart when its time is up | two systems are neighbours only when both say so |
| again | a new question every minute, and the terms are worked out anew with every answer | all of the above is still so | the last proof grows old | two systems are neighbours only when both say so, what two systems agreed is worked out again with every proof |
| watch | each shows the state, the age of the last proof, the terms, and why | a person or a program can see it wear before it is gone | a warning while it is still open | a tie tells how old its proof is and warns before it closes |
| wear | the state is read from the age of the last proof alone | nothing: this is what happens when nothing is proven | open, quiet, closing, apart, each when its time is up | two systems are neighbours only when both say so, a silent neighbour is withdrawn and nothing inside stops |
| end | a side takes the name away | one no is enough | the other is no longer answered, and the tie wears away there too | two systems are neighbours only when both say so |

## What they settle

Both work it out by the same rule from the same two words. Nobody votes and nobody decides for the other.

| term | each says | agreed | otherwise | held by |
|---|---|---|---|---|
| shape | the shapes of news it can read | the newest that both can read | apart | a hello that does not fit is refused with its reason |
| offers | what its policy lets out, and what it lets in | what one lets out and the other lets in | a tie with nothing in it, and it says so | a system tells its neighbour only what its policy lets out |
| notice | how long before an offer ends it will say so | what the giver says; the user takes it or does not use the offer | the offer is not used | an offer that is used is not ended before its notice |
| share | how much it will hear and answer | the smaller of the two | the rest waits | one neighbour cannot drown the rest |
| life | how long a proof is good for, to itself | nothing: each side keeps its own, by its own clock | the stricter side closes first, and the other follows | two systems are neighbours only when both say so |

## What is told

The same three things inside a system and between two, as Kubernetes tells anyone who watches; and a call.

|  | says | Kubernetes says | when lost |
|---|---|---|---|
| all | everything there is, at one number; the system itself comes first | list | asked for again |
| change | one object as it is now, or that it is no more | watch event | the next number shows a hole, and all is asked for |
| mark | nothing newer than this number; I am here | bookmark | after a while the tie is quiet |
| call | do this, or show me that, with who is asking | a request | the caller is told that nobody answered |

| each carries |  |
|---|---|
| from | the id of the system that made it |
| number | which count this is, and one more than the last in it; so a hole is seen, and an older count is refused |
| shape | which form it has; an unknown part is passed over and said |
| class | how much would be lost with it; the road looks at this |
| sign | the maker's signature over the rest |

| road | is | between | may carry | without it |
|---|---|---|---|---|
| log | the history, over QUIC in the binary, sealed between members | engenhos | Declared, ConsensusMetadata, IdentityAndSecrets, Observed, Derived | no new decision until most seats are back; pods run on |
| gossip | what engenhos say of themselves, over the same QUIC | engenhos | Observed, Ephemeral | growing slows to asking again; it never stops |
| bus | NATS, Vector and change capture, delivered by Helm, off until asked for; they reach engenho through its API | systems | Observed, Derived | nothing inside the system notices; neighbours go quiet |
| line | a sealed line from one engenho to another, opened by both and read by nobody between | systems | Observed, Derived, Declared, IdentityAndSecrets | it is opened again; a home that was given stays given |
| content | closures and images by hash, from any engenho that has them | anyone | Content | the cloud's store or a cache is asked instead |
| disk | a volume, held by one machine at a time | pods | WorkloadData | the pod waits for its volume, or for the copy of it |

## Finding any system

A long name is a walk: each name is read by the system the last one led to.

| rule | so |
|---|---|
| a name is given by the one who uses it | no two systems ever have to agree on one, and there is no list of all |
| a long name is read one name at a time, by whoever holds the next one | it always ends, and each system knows only its neighbours |
| what is written down is the walk and the id it must end at | a name that now leads elsewhere is refused, never followed |
| more than one walk may be written down for one id | no system on the way is needed by everyone |
| a call goes straight to what was found, as a stranger | it gets what the edge there gives a stranger, until the two name each other |

## The edge

Who and what may be in a system is what it declares here, and nothing else.

|  | says | starts as | when it is changed |
|---|---|---|---|
| admits | which engenhos may open a tie, by claim and by what they prove | none but the first | those now outside are listed, then their ties close one by one |
| most | how many engenhos, how much store, how many writes | none: measured first | at the band it says it is full, and new namespaces go elsewhere; none is put out |
| homes | which namespaces may have their home here | all made here | those now outside are listed, and handed over when a person says |
| neighbours | which systems, by id, under which name; what each is told and what is believed of it | none | a tie opens or closes; what is told changes from the next number on |
| strangers | what a system we have not named may call | nothing | from the next call on |

## What lives where

Changed in one place only. A neighbour learns no more than the third column.

| what | changed in | a neighbour may learn | goes to another system |
|---|---|---|---|
| running pods, caches | engenho | nothing | never; made again |
| an engenho's own key | engenho | nothing | never |
| events, logs, numbers | engenho | what policy lets out | never; they leave by the bus |
| every hold but a home, and the engenhos and addresses they are about | system | how much room there is | never; made again |
| a namespace and all in it | system | that its home is here | its home is handed over, whole |
| secrets | system | nothing, not even a name | with their namespace, by the sealed line |
| volumes | system | nothing | with their namespace, or they stop the move |
| custom kinds, classes, roles for the whole system, webhooks | system | which version it has | never; each system takes its own copy from git |
| who may do what | system | nothing | never; a person's name comes from outside, rights are given here |
| offers | system | what policy lets out | never; told again |
| what is declared for all | git | everything | each system takes it when it can, and says so |

## What may be done to systems

Five changes are real. The rest are made of them, so they have no rule of their own.

| change | does | made of | refused when | stopped half way |
|---|---|---|---|---|
| found | an engenho that is apart makes a system, of which it is all |  | it has a tie already | a system that nobody has named |
| open | a tie opens |  | one side does not name the other, or what they prove does not fit | apart, and it says why |
| close | a tie closes |  | it is the last seat, or a handover is under way | closing, until its time is up |
| give | a hold gets another holder, and its number rises |  | the giver does not hold it, or the taker is not ready | one holder or, for a moment, none; never two |
| end | a system stops for good, and says so signed by its founding key alone |  | it is still a home, or has more than one engenho | silent, and its id is not free |
| join | an engenho becomes a member | open | the edge does not admit it, or its store is not empty | apart, and it may ask again |
| leave | a member goes | give, close | it has the last copy of a volume | still a member, and takes no new pods |
| meet | two systems become neighbours | open | only one names the other | each waits, and says for whom |
| part | two systems stop being neighbours | close | a handover between them is under way | one has closed; the other finds it quiet, then closes |
| rekey | a system signs with another key | give | the founding key did not sign it | the new key is told by every road; a key lives for a declared time and is then refused, seen or not |
| hand_over | a namespace gets another home | give | the taker lacks a kind it rests on, has the name already, or a volume cannot go | one home or, for a moment, none; never two. A release carries the home's number and is good once, and a copy that is not released to is destroyed |
| move | an engenho goes to another system | leave, join | either part is refused | apart, and it holds nothing |
| redraw | the edge is declared anew | move, hand_over | a person has not seen what would move | the new edge holds for all who ask; those outside go one by one |
| split | one system becomes two | found, meet, hand_over, move | either would have no seat | two neighbours, and each namespace has one home |
| merge | two systems become one | hand_over, move, part, end | a name is held on both sides | two neighbours, one of them smaller |

## What it costs

Nothing here grows with how many systems there are.

| what | grows with | bound by |
|---|---|---|
| what one engenho stores | objects | the edge, most |
| what one write waits for | seats | five seats |
| what the orderer sends for one write | seats | the rest take it from each other |
| how fast one system writes | disk | its orderer's disk; then a new system |
| what a system holds of others | neighbours | the edge, neighbours |
| what one change tells between systems | neighbours | only those whose policy lets it out |
| how long it takes to find a far system | walk | the names in the walk, then none: what was found is kept |
| how many must agree on a name | nothing | one: whoever uses it |

## Environments

One declaration raises a whole environment on an engenho that already runs. The same steps lead to a cloud, and only the last one is real.

```mermaid
flowchart LR
  maker --> beside --> shut --> simulated --> real
```

| step | does | proof | real |
|---|---|---|---|
| maker | the controller starts as a pod on a throwaway engenho | it makes and removes a namespace, and engenho runs without it | ➖ |
| beside | it raises a whole engenho system in a machine on the same host | the system says who it is, runs a pod, and is gone | ➖ |
| shut | the same, airgapped, and then a road is opened on purpose | the alarm is told, and the result stops counting | ➖ |
| simulated | the same declaration, in a cloud that loses and repeats answers | every step is stopped once, and the cloud is empty at the end | ➖ |
| real | the same declaration, in our own account, by a person's word for that run | one engenho on spot says how long it took, and the account is empty after | 🔴 yes |

## What is declared

Only what it holds must be said.

| part | says | starts as |
|---|---|---|
| place | where it stands: a namespace, a machine, or a cloud | a namespace |
| contents | what is in it: charts, closures, or a bare engenho system | must be said |
| seed | what it begins with: nothing, made data, or a copy | nothing |
| ends | when it is taken down, whatever happens | 2h after it was asked for |
| most | how much it may use and cost | one machine |
| egress | what outside it may call, one row each | nothing |
| airgap | whether being closed is proven and watched, and what is carried in | off |
| when_disturbed | what follows after a disturbed airgap was told: nothing more, stop, or remove | nothing more |

## Where it stands

Built in this order.

| place | is | closed by | ended without its maker by |
|---|---|---|---|
| namespace | a namespace on the engenho that makes it | rules in the kernel of each host it runs on | the engenho it stands on |
| machine | a virtual machine on the same host, with an engenho system of its own | a network with no way out, held by the host and not by the machine | the host |
| cloud | a system on ground its maker declared, simulated first | a network with no gateway, held by the cloud's own rules | a rule in the cloud that needs neither the maker nor the machine |

## The life of an environment

Every way ends in gone.

```mermaid
stateDiagram-v2
  [*] --> wanted
  wanted --> making
  wanted --> removing
  making --> proving
  making --> removing
  proving --> ready
  proving --> disturbed
  proving --> removing
  ready --> disturbed
  ready --> removing
  disturbed --> removing
  removing --> gone
```

| state | means | within |
|---|---|---|
| wanted | declared; what it needs is known to fit, or it is refused | 1m |
| making | its ground is made and closed; nothing of its own has started | 30m |
| proving | the airgap is tried, then what it holds starts and says it is ready | 30m |
| ready | in use, and tried again on a beat | its declared time |
| disturbed | a road was open or nobody could say it was shut; told, and never ready again | its declared time |
| removing | all it made is ended, then looked for | 30m, then a person is told and it goes on |
| gone | nothing with its mark was found; what it proved is kept | for good |

## The airgap

Off until it is asked for. The first part keeps it; the others are how we know.

| part | does | catches |
|---|---|---|
| closed | the way out is never made; what must cross is carried in by hash | all of it, by there being no road |
| proven | each road is tried from inside before anything starts | a rule that is late, or was never put in |
| watched | the rules are read against the declared ones, and the roads tried again from both sides | a rule taken away, a road added, a host changed |
| told | an alarm names the road, the side and the time, and the environment is disturbed for good | a result that would have been believed |
| kept | what was declared, tried and seen is signed in one chain | a proof that was changed afterwards |

| try | of | must |
|---|---|---|
| itself | a service inside the environment | ✅ answer |
| names | a name that only the outside knows | 🔒 not answer |
| world | an address outside, on both address families | 🔒 not answer |
| host | the host it stands on, its API and its other pods | 🔒 not answer |
| cloud | the cloud's own door that gives out keys | 🔒 not answer |
| inward | each address inside, asked from outside | 🔒 not answer |

- a try proves the roads that were tried, at the time they were tried; between two tries the number of the rules is what is trusted
- whoever holds the host holds the airgap: a host that lies about its rules is found only by a try from another machine
- it is about networks; what leaves by timing, by a shared processor or by a person is not seen
- a simulated cloud says our steps are right; only a real one says the cloud does what we believe

## What it says of itself

Seen, never asked.

| part | says |
|---|---|
| state | where in its life it is, and since when |
| step | the one thing it waits for, in words, and until when it will wait |
| trouble | what the last hand could not do, or absent |
| until | when it ends, as a time and not as a length |
| made | each thing that was made for it: its kind, its name there, and whether it was seen since |
| looked | once it is being removed: the mark it looked for, in which kinds, and how many are left |
| enter | how to reach it, by reference; never a key |
| airgap | off, or the last good try, the number of the rules then, and the roads tried |
| disturbed | the first road that was open, from which side, and when |
| record | the hash of the last row of its record |
| counts | whether what was tried in it may be believed, and why not |

## What the maker does next

The first line that fits wins. It is blue, and it touches nothing.

| when | does | then |
|---|---|---|
| it was asked to go, its time is up, or its state is late | remove | removing |
| it is removing and its mark is found | remove what was found, the rule that ends it last | removing |
| it is removing and its mark is found nowhere, twice | write the last row of its record | gone |
| it would pass its most, or a place cannot hold it closed | say why, make nothing | removing |
| a road is open, the rules have another number, or the watcher is silent | tell it, and what follows is `when_disturbed` | disturbed |
| nothing says when it ends | end_at | making |
| its place is not there | close, then raise | making |
| its place is there and was not tried | try | proving |
| every road is as declared and nothing was started | start | proving |
| what it holds says it is ready | say so, with how long it took | ready |
| it is ready and the beat is due | try | ready |
| none of these | wait for the next change | as it was |

## The maker's hands

The same words in every place, so the rules never ask where they are.

| hand | does | in a namespace | in a machine | in a cloud |
|---|---|---|---|---|
| look | all that carries this environment's mark | a list by label over every kind | the host's machines, disks and networks by name | the cloud's list by tag |
| end_at | write the end where something other than the maker keeps it | a time on the namespace, kept by engenho | a time on the machine, kept by the host | a rule in the cloud, made before the machine |
| close | make the place with no road out but the declared ones | policies in the kernel of each host | a network on the host with no uplink | a network with no gateway, and rules that name each road |
| raise | make what the environment stands in | a namespace, with its limits | a machine from our image | a machine from our image, on spot |
| try | ask along each road, and say what answered | a pod inside, and one outside | a program in the machine, and one on the host | a program in the machine, and one beside the maker |
| start | let what it holds start | its charts and closures | what the first engenho carries | what the first engenho carries |
| remove | end one thing it made; what is gone already is no error | the namespace, and what outlives one | the machine, its disk, its network | the machine, its ground, and last the rule that would end it |

## What is done to it on purpose

Each is a test.

| fault | must follow |
|---|---|
| the maker is killed after each step | it goes on, and nothing is there twice |
| the maker is ended for good | the environment ends at its time |
| an answer is lost after a thing was made | the thing is found by its mark |
| a rule is taken away | it is told before the next beat ends |
| a rule is taken away and put back between two tries | it is told, by the number of the rules |
| a second interface is put into a pod or a machine | it is told, by the road it opens |
| a name outside is asked for | no answer, and no question leaves |
| the network inside is dead | the tries prove nothing, and it is not ready |
| the watcher is stopped | it is told like an open road |
| a file is carried in with another hash | it does not enter, and nothing starts |
| a row of the record is changed or left out | the check without us says which |
| a road is opened before the first program starts | the program does not start |

## One row of its record

Chained by hash, and signed.

- the hash of the row before
- the environment's own id, and the number of its declaration
- what happened: declared, closed, tried, started, disturbed, removed, looked for
- for a try: each road, the side it was tried from, what must happen and what did
- the number and the hash of the rules in place
- which engenho saw it, on which build, and at what time
- its signature

## Built from

What is there, and what the plan adds.

| part | 🟢 has | ⚪ lacks |
|---|---|---|
| the kind | custom kinds with defaults and checks, served by engenho | its schema, rendered from `declaration` and `shows` |
| the rules | blue run inside Rust by engenho-blue; typed kinds in blue | the table above as one blue function |
| the eyes | watch, list and mark over the API, as any client has them | blue has no words for them yet, so the pod's Rust reads for it |
| a namespace, closed | a network for each native pod, the policies in the kernel, and no road out where the namespace is airgapped | the same for a pod of a container runtime |
| a pod with no network at all | a pod that declares no network gets an empty one, on Linux | a closed group that can still speak inside it |
| a machine | tests that start a whole engenho in a machine with no network card | the same machine raised by a pod, from an image, with an end |
| ground in a cloud | pangea-operator applies declared infrastructure and refuses to delete what nobody asked to | the declared ground of one environment, and its limit |
| buying a machine | nothing | the cloud's verbs, first over the simulated one |
| the alarm | events, conditions and numbers that any watcher reads | one number for each environment that says its airgap holds, and an alarm on its absence too |
| the record | BLAKE3 chains and ed25519 signatures, used by the store | the rows of `record`, and a check that runs without us |

## Inception

From nothing to two systems that know each other. A step leans on nothing a later one brings.

```mermaid
flowchart LR
  seal --> first --> carried --> declared --> copied --> bus --> second --> lost
```

| step | does | needs | proof |
|---|---|---|---|
| seal | a founding key is made and kept away from every machine | a person | it signs a working key, and is put away |
| first | one engenho starts on an empty disk, makes a system of one and serves | the binary and its working key | it answers, and says it has no bus and no neighbour |
| carried | it applies what it carries and runs its first pod | its own store of closures; no network | a pod is ready with the network off |
| declared | it takes the rest from git | git, and the key that opens secrets | what git says and what is here are the same |
| copied | its store is copied outside and the copy is opened once | a place outside it | another engenho started from the copy, shut off from the rest, says the same, then is thrown away |
| bus | NATS, Vector and change capture come up on it as pods | what it carries | a change made here is read from the bus, then the bus is emptied and it is read again |
| second | another system takes the same steps alone, and each names the other by its id | one commit on each side | each sees the other's offer, and neither holds the other's key |
| lost | the bus is ended, then one system, then all of them at once | nothing new | nothing inside the others stops, and all come back in any order |

## Owed

In building order. The name is the test that will hold it. An arrow means a step waits for something in the other; steps with no arrow between them can be built side by side.

```mermaid
flowchart TD
  trial["trial · 1<br/>what clients saw under faults is judged, and a rare failure can be played again"]
  keep["keep · 2<br/>a store holds far more than its memory, and comes back from a copy"]
  face["face · 0<br/>a program written for Kubernetes finds what it was promised"]
  inception["inception · 2<br/>a system starts from nothing, and a second is introduced to it"]
  bind["bind · 17<br/>systems hear each other over packaged NATS, Vector and change capture"]
  boot["boot · 3<br/>one engenho starts on EC2 from our image, and how long it took is known"]
  join["join · 3<br/>a second machine joins with the binary we ship"]
  reach["reach · 1<br/>pods on two machines are one system to each other"]
  close["close · 0<br/>a pod reaches what it declared and nothing else"]
  environment["environment · 6<br/>one declaration raises a whole environment, closed if it asks, and leaves nothing behind"]
  leave["leave · 0<br/>machines come and go and nothing is lost"]
  breathe["breathe · 14<br/>the system buys and returns its own machines"]
  abroad["abroad · 6<br/>an engenho that runs raises another in a cloud, and takes it down"]
  warm["warm · 5<br/>room is ready before it is needed"]
  renew["renew · 4<br/>a chart changes what machines are made of"]
  span["span · 21<br/>many systems answer as one, and a namespace can move between them"]
  reshape["reshape · 8<br/>a system is split, joined to another or redrawn while it serves"]
  split["split · 4<br/>one system writes faster than one log allows"]
  etcd_face["etcd_face · 1<br/>someone else's control plane keeps its state here"]
  boot --> environment
  breathe --> abroad
  environment --> abroad
  boot --> warm
  breathe --> warm
  breathe --> renew
  boot --> renew
  bind --> span
  span --> reshape
  bind --> reshape
```

### trial: what clients saw under faults is judged, and a rare failure can be played again

- ⚪ **a whole system runs again from one seed**. Network, clock and disk are ours in the run, so a rare failure is played again until it is understood.

### keep: a store holds far more than its memory, and comes back from a copy

- ⚪ **what is stored may be larger than memory**. Memory is a cache with a size, not the store.
- ⚪ **a large value is kept once by its hash**. The object names it, and any engenho that has it can give it.

### face: a program written for Kubernetes finds what it was promised


### inception: a system starts from nothing, and a second is introduced to it

- ⚪ **the same chart and the same module make the same system each time**. A whole system is described by its values and options alone: what they render is the same byte for byte, every one of them changes something a test can see, and a system made twice from them agrees.
- ⚪ **what binds systems is carried and needs no network to start**. The bus comes by hash, its charts already rendered, since engenho has no Helm engine of its own yet.

### bind: systems hear each other over packaged NATS, Vector and change capture

- ⚪ **a neighbour is read as anything in kubernetes is watched**. All of it, each change, and a mark now and then: no words of our own on the bus.
- ⚪ **a slow bus never slows a write**. The bus reads behind the store and is never waited for.
- ⚪ **a change is told again until the bus has stored it**. Change capture moves its place only when the bus says stored.
- ⚪ **a change told twice is taken once**. Every change has one name, made of who said it, about what, at which version.
- ⚪ **news that was missed is noticed and asked for**. Each stream counts its own news, so a hole is seen and the list is asked for again.
- ⚪ **the bus can be emptied and engenho says it all again**. The bus keeps news, never truth. Its default settings can lose what it said it stored.
- ⚪ **news is believed for its signature and not for its road**. Each system signs what it says, so any road will do.
- ⚪ **each message is held by a recorded example**. The bytes are kept, so a change of shape is seen before a neighbour sees it.
- ⚪ **one neighbour cannot drown the rest**. Each has its own share of what may be told and what may be asked.
- ⚪ **each system has its own bus and none is the middle of all**. Neighbours link their buses; there is nothing everyone depends on.
- ⚪ **a bench runs many systems and breaks any road between them**. Lost, late, twice, out of order, or one way only: every later promise between systems is tested on it.
- ⚪ **an offer that is used is not ended before its notice**. This is what two systems may lean on in each other, and nothing more.
- ⚪ **news is told by its maker alone and never passed on**. So nothing can go round, and nothing held grows with systems that are far away.
- ⚪ **a thousand systems cost each one no more than ten do**. Measured on the bench: what each holds, says and waits for.
- ⚪ **an older system reads the news of a newer one**. News says its shape, and what is not known is passed over, never guessed.
- ⚪ **logs and numbers leave by vector and never enter the store**. They are the most bytes and the least truth.
- ⚪ **systems all started cold at once find each other in any order**. None waits for another to be first.

### boot: one engenho starts on EC2 from our image, and how long it took is known

- ⚪ **one module renders the image of every cloud and architecture**. The AMI, the raw disk and the qcow2 are one NixOS module, x86_64 first.
- ⚪ **an image holds no key no name and no store**. A thousand machines can start from one image and none is another.
- ⚪ **a machine says how long it took from launch to first pod**. Every later choice of source is made from this number, so it is measured first.

### join: a second machine joins with the binary we ship

- ⚪ **each proof of birth stops what it says it stops**. A token used twice, a token from another machine, and the right machine with the wrong image.
- ⚪ **one life of a tie is tried for engenhos and for systems**. Joining a system and becoming a neighbour are the same five states in one piece of code.
- ⚪ **a member takes the history from any other and not only from the leader**. So the leader sends to the seats alone, and a large system costs it no more than a small one.

### reach: pods on two machines are one system to each other

- ⚪ **a pod on a Mac is held to its access**. Today it runs as the daemon and sees what the daemon sees; Linux holds it already.

### close: a pod reaches what it declared and nothing else


### environment: one declaration raises a whole environment, closed if it asks, and leaves nothing behind

- ⚪ **a whole system stands in a machine of its own and proves itself**. A bare engenho starts from the image, says who it is, runs a pod, and is taken down.
- ⚪ **a road that opened and shut between two tries is told**. The rules have a number that rises when they change, and a try reads it too.
- ⚪ **a disturbed airgap is told and what was tried in it stops counting**. The alarm names the road, the side and the time. It is never ready again, even if the road is shut again.
- ⚪ **a watcher that falls silent is told like a road that opened**. No answer is not a shut road.
- ⚪ **what crosses an airgap is carried by hash and named in the declaration**. Closures and data come in as files with a hash; only results go out, and each is listed.
- ⚪ **the proof of an airgap can be checked by someone who was not there**. What was declared, tried and seen is one signed chain; a row that was changed or left out shows.

### leave: machines come and go and nothing is lost


### breathe: the system buys and returns its own machines

- ⚪ **both clouds answer the same tests**. The simulated cloud and AWS are held to one contract.
- ⚪ **a second try at one claim buys one machine**. The claim is committed first, and its name is the token the cloud sees.
- ⚪ **a machine no claim explains is ended**. What the cloud lists and what is claimed are compared, both ways.
- ⚪ **need already answered buys nothing twice**. Machines on their way are counted before more are claimed.
- ⚪ **a ceiling stops buying and tells a person**. The last machine allowed is the last one bought.
- ⚪ **growing goes on without gossip**. News lost is asked for again; only a lost majority stops a claim.
- ⚪ **a karpenter pool written elsewhere works here**. NodePool and NodeClaim are served in process and mean the same.
- ⚪ **breathe asks for machines here as it does on karpenter**. It mints NodeClaims already; it must need no word changed.
- ⚪ **with no spot to be had a pod waits and a person is told**. On-demand is off until somebody turns it on.
- ⚪ **a changed setting is one new generation and no restart**. Declared in git, held in memory, taken whole or refused whole.
- ⚪ **a setting tells what it will move before it moves it**. The machines and pods it reaches are listed, then it acts.
- ⚪ **a reclaimed machine leaves no gap in any service that can move**. The default of every pool: votes and leases go first, new pods are ready, then old ones end.
- ⚪ **room for moved pods is breathed out of the machines already here**. Breathe shrinks what is oversized in place, which is quicker than a new machine.
- ⚪ **a pod that cannot move without a gap says so before it is placed on spot**. One copy on one disk has a gap; the owner reads it at the start, not at the reclaim.

### abroad: an engenho that runs raises another in a cloud, and takes it down

- ⚪ **an environment in a cloud stands on ground its maker declared**. Its network, its limit and its rules are declared, and applied by the infrastructure operator beside the maker. No key enters it.
- ⚪ **a maker in a cloud can touch only what carries its own mark**. What it may do is held by the cloud, not by its own care.
- ⚪ **a machine in a cloud ends at its time though everything that made it is gone**. The cloud itself ends it, by a rule made before the machine is.
- ⚪ **one declaration is walked to an empty cloud on the simulated cloud**. Made, closed, proven, disturbed and removed, while the cloud loses and repeats answers.
- ⚪ **no real machine starts without a person's word for that run**. The real cloud is off. Turning it on names one run, its most and its end, and is used up by it.
- ⚪ **a system raised by another runs on when its maker is gone**. It has its own founding key and history. Its maker is a neighbour, and may be let go.

### warm: room is ready before it is needed

- ⚪ **room kept free covers what arrives while a machine comes**. The floor is sized from the measured time and the measured arrivals.
- ⚪ **a stocked machine wakes on the image its pool names**. Old stock is replaced while it sleeps.
- ⚪ **a woken machine is given a new proof for its claim**. Its first token died in minutes, and it may have slept for days.
- ⚪ **spare room outlives the largest machine that may be taken back**. Two minutes are less than a new machine takes, so the room must be there first.
- ⚪ **an auction in the background keeps the next offer ready**. Its own system, behind breathe's auction seam. Until it exists the cloud's own choice is taken.

### renew: a chart changes what machines are made of

- ⚪ **nothing writes a ring outside its own**. A chart can ask for another image; it can never edit a running floor.
- ⚪ **every ground a system can stand on starts and ends cleanly**. Given, tended and own are each raised and taken down on the simulated cloud.
- ⚪ **a system on its own ground cannot remove what it stands on**. To delete or replace the ground takes a hand from outside.
- ⚪ **a new image takes one machine before it takes the rest**. The first must be ready and stay ready; the image before it is kept.

### span: many systems answer as one, and a namespace can move between them

- ⚪ **every namespace has one home and any system can name it**. It is known by the system that made it and its name, so no two systems ever have to agree on a name.
- ⚪ **a person is the same person in every system**. One source of names, and each system still decides what the name may do.
- ⚪ **a request is answered by the home of what it asks for**. Any system takes the request and hands it to the one that decides.
- ⚪ **a list over many systems names the ones that did not answer**. Part of an answer is never shown as the whole.
- ⚪ **a new namespace goes where there is room**. Room is what the systems tell each other, and this is what uses it.
- ⚪ **what belongs to no namespace is the same at every home or the move is refused**. Custom kinds, classes, roles and webhooks: a namespace rests on them.
- ⚪ **a handover goes by its own sealed line, opened by both sides**. A move carries secrets and what was declared, which no news does.
- ⚪ **a namespace moves home and loses no change**. Copied, stopped, caught up, handed over; watchers list again, and a volume moves with it or stops the move.
- ⚪ **a system that came back asks before it acts**. It asks each neighbour who holds its homes, takes the next number and has them refuse any up to it, and ends no machine until a person agrees.
- ⚪ **a handover cut at any point leaves one home**. The model in the spec tries every order; this tries it with real stores and a power cut.
- ⚪ **a short name is the one here and a long name says which system**. Nothing here changes its meaning because a neighbour came.
- ⚪ **a far system is found by a walk of names each hop gives its own**. Nobody knows them all; each reads one name and hands on the rest.
- ⚪ **what a walk finds is believed only if it is the id that was asked for**. The id is made from a key, so what was found can prove itself.
- ⚪ **a walk that breaks is tried another way**. No system on the way is needed by everyone.
- ⚪ **a far system is called as a stranger and gets only what strangers get**. Nothing, unless its edge says so; being found is not being trusted.
- ⚪ **two systems may use the same addresses and still meet**. They meet at a gate that each side owns, so nobody hands out ranges.
- ⚪ **a lost home is opened again elsewhere and the old one cannot come back**. From its last copy, by a person's word, and what was lost since is told.
- ⚪ **what is declared for all systems says which ones have it**. One commit, and a list of who is behind.
- ⚪ **one work is shared over several systems and each knows its share**. This is how something grows past one system: declared once, with a share for each.
- ⚪ **the road between systems is changed by a setting**. NATS first; the sealed line in the binary can carry the same news.
- ⚪ **a pod reaches a service that a neighbour offers**. The offer is a name here and a path to there.

### reshape: a system is split, joined to another or redrawn while it serves

- ⚪ **a system says it is full before it is**. Its members, its store and its writes each have a measured limit, and a person is told at the band.
- ⚪ **an edge that is redrawn says what will move before it moves**. The engenhos and namespaces it reaches are listed, then it acts.
- ⚪ **an engenho moves to another system and brings no history**. Released here, emptied, admitted there: three steps that each stand alone.
- ⚪ **a system is split by handing over and its quorum is never cut**. A new system is made, namespaces are handed over one by one, and engenhos follow.
- ⚪ **a name held on both sides stops a merge before it starts**. All of them are listed, and nothing is renamed or overwritten.
- ⚪ **a system that ended is never believed again**. Its neighbours remember the end, signed by its founding key alone.
- ⚪ **two systems become one by handing over and the emptied one is ended**. The same steps as a split, the other way; two histories are never mixed.
- ⚪ **every change of systems is run on real engenhos while roads break**. Each row of changes in the spec, on the bench, stopped at each step.

### split: one system writes faster than one log allows

- ⚪ **each kind is ordered apart and compared only with its own**. Kubernetes compares versions inside one kind, so a kind is the smallest thing with an order of its own.
- ⚪ **a change across two orders is whole or not at all**. A volume and its claim are bound in one step today, and they are two kinds.
- ⚪ **each voter leads its share of the orders**. One machine's disk stops being the limit of all writes.
- ⚪ **a kind too busy for one order is split and lists as one**. The list waits until every part has passed one number.

### etcd_face: someone else's control plane keeps its state here

- ⚪ **a kube apiserver we did not write runs on engenho**. Transactions, leases, compaction and copies. It needs one number for all keys, so it lives in a system that is not split.

## In the way today

Read from the code. When the code changes, the check says so.

| 🔴 today | where | ended by |
|---|---|---|
| a node cannot say which cloud machine it is | `engenho-runtime/src` | each proof of birth stops what it says it stops |
| nothing here asks a cloud for a machine | `engenho-runtime/src` | a second try at one claim buys one machine |
| the whole state is held in memory | `engenho-store/src/state.rs` | what is stored may be larger than memory |
| the etcd door refuses every write | `engenho-etcd/src/server.rs` | a kube apiserver we did not write runs on engenho |

## Decided

By the operator, newest last.

- a machine is an equal member of its system; gossip stays inside one system, and systems speak where they meet
- engenho may ask any cloud for what it needs, directly
- spot alone is the default; an auction in the background comes later, as its own system
- nothing real starts in a cloud until all that can be proven without one is proven, and a person says so again before the first machine
- Karpenter's kinds are the face, and we add to them where we want more
- a system may own the network around it, or live in one that others own
- the rules of growing are blue inside engenho, set in memory by what git declares
- a machine being taken back is left without downtime, by default, with breathe
- where a system ends is declared, not fixed; a system joins any number of others, each with its own id and type
- systems may be bound together by packaged change capture, NATS and Vector; it need not all be built in
- an engenho is one machine that runs the software; what shares one history is an autonomous system
- we grow by more engenhos, and how systems form, change their edges, join and speak is designed here, locked and tested
- the seats of a system order what is declared there, in one line of numbers; an object has no owner of its own
- this spec is about the engenho system; the clusters that run today are not weighed in it
- a tie between systems is negotiated and proven once, then proven again and watched for as long as it lasts; by default it wears away
- a cloud is first tried from an engenho that already runs: a controller on it raises whole environments, with its decisions in blue and our own Rust under them
- an environment may be airgapped by its declaration: closed, proven closed, and an alarm when that is ever disturbed
- what environments are is written in this spec before any of it is built
- the end is one backend without a limit for all that has a kubernetes face, so what makes it grow is built first
- a person is asked only for what nothing else can decide, and no other work waits for the answer
- what runs on a system is delivered as a helm chart and what a machine is as a nix module; every setting of it is a value of the one or an option of the other

## For the operator

Built as written until answered.

| ❓ | built as | against |
|---|---|---|
| what does the first environment hold | a bare engenho system in a machine on the same host, since that is what is tried in a cloud next | an app in a namespace is quicker, but tries no inception |
| what follows when an airgap is disturbed | it is told, nothing in it counts any more, and it is left standing to be looked at | stopping or removing it at once is safer, and loses what would explain it |

## Rings

One writer each, never from further in. An inner ring asks; it does not write outward.

| ring | written by | changed by asking for |
|---|---|---|
| ether | whoever the system's ground names, through declared infrastructure | a commit that the ground's owner applies |
| image | the image build, from one Nix module | a pool names another image; machines are replaced, never edited |
| birth | the cloud, once, when the machine starts | a new machine |
| system | the elected voters, through one leader | a write to the API |
| release | a node release object, applied by the node itself | a chart that names the release |
| workload | Helm and git | nothing; it is the innermost |

## Grounds

Who owns the network a system stands on. All three are valid.

| ground | is | applied by | engenho may | starts | ends |
|---|---|---|---|---|---|
| given | somebody else owns the network, and we are guests in it | their own tools | read it, and start machines where it is told to | the names of the network and the role are handed in | its machines are ended; the ground is not ours to end |
| tended | a neighbouring system owns it for us | pangea-operator on the neighbour | ask by commit; the neighbour applies | the neighbour makes the ground, then the first machines; an environment raised in a cloud starts so | the neighbour ends both, and the cloud ends the machines at their time if it does not |
| own | the system controls the network around itself | pangea-operator inside it | add and change; to remove or replace takes a hand outside | a seed makes the ground and the first machines, then the system adopts both by import, with nothing to change as the proof | it is handed back to a seed or a neighbour first |

## The image

one NixOS module; every format is a rendering of it

| formats | architectures | first | holds | never holds |
|---|---|---|---|---|
| ami, raw disk, qcow2 | x86_64-linux, aarch64-linux | x86_64-linux | a kernel and a floor; one engenho; the closures most pods need, so a first pod waits for no download | a system key; a node name; a store: /var/lib/engenho is empty until the first boot |

## Joining

A machine proves which claim it answers.

| proof | is | stops |
|---|---|---|
| token | a secret for one claim, good once and for minutes | a machine nobody asked for |
| cloud | a request signed by the machine's own cloud role, checked by the cloud | a stolen token used from another machine |
| measured | the machine's security chip states which image it booted | the right machine running the wrong image |

## The life of a machine

Every state has a time limit and a way out. The limits are first settings, not measurements.

```mermaid
stateDiagram-v2
  [*] --> wanted
  wanted --> asked
  wanted --> gone
  asked --> born
  asked --> lost
  born --> here
  born --> stocked
  born --> lost
  stocked --> waking
  stocked --> leaving
  waking --> here
  waking --> lost
  here --> leaving
  here --> lost
  lost --> here
  lost --> leaving
  leaving --> gone
  leaving --> lost
  gone --> [*]
```

| state | means | within | then |
|---|---|---|---|
| wanted | a claim is committed; nothing is bought | 30s | gone |
| asked | the cloud was asked, with the claim's own name as the token | 2m | lost |
| born | the cloud named a machine; it has not spoken yet | 5m | lost |
| stocked | booted once, then stopped, waiting to be needed | 7d | leaving |
| waking | started again from stock | 2m | lost |
| here | it spoke; its tie says how it does, and when that rests apart the machine goes | 14d | leaving |
| lost | nothing is heard; the cloud is asked what is true, and only its word makes a machine gone | 2m | leaving |
| leaving | its tie is closed, then the machine is ended | 20m | lost |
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
| band | grow at, shrink at, aim at | 85, 70, 80 | trend, idle, asked, leaving |
| room | how much is kept free | 0 | buffer, room, stocked, asked |
| stock | how many machines sleep ready | 0 | buffer, stocked, waking, leaving |
| age | how old a machine may grow | 14d | drift, here, leaving |
| pace | how many machines may change at once | 1, then a tenth | drift, notice, idle, leaving |
| patience | how long a pod waits before a dearer source that is on | 2m | waiting, asked |

## The network of a pod, as settings

Every one starts as what a node does today.

| setting | says | may be | starts as | never |
|---|---|---|---|---|
| native_pods | whether a native pod stands in the network of its host or has its own | host, own | host | own without a range of addresses for the node: the pod is refused and told why |
| policy | what is done with the rules a network policy asks for | computed, enforce | computed | enforce where the kernel does not take the rules: the pods they are for do not start |
| policy_covers | which pods the rules hold | selected, all | selected | a pod nobody selected shut by surprise: `all` is said, never assumed |
| pod_names | who answers a pod with a network of its own when it asks for a name | system, none | system | an answer that leaves by a road the pod does not have |
| pod_link | who makes the interface of a native pod | engenho, cni | engenho | cni without a file that says how: the pod is refused and told why |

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
- one solver sees the whole system; two never pack the same pods
- the scaler never waits for a machine it must create in order to run
- a new rule only tells what it would do until its telling is right

## What a cloud must answer

Built in this order: simulated, aws.

| verb | means |
|---|---|
| events | notices of machines being taken back; a hint, never the truth |
| evidence | check a machine's proof of who it is |
| launch | one attempt for one claim; the same claim twice is one machine |
| list | every machine that carries this system's id, with its claim |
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
| System | engenho | who this system is, where it ends and how large it may be |
| Neighbour | engenho | another system, its key, what is told to it and believed from it |
| Offer | engenho | what a neighbour lets us use; written by engenho, never by hand |
| Home | engenho | which system holds a namespace, under which number, and how far a handover is |
| NodeClass | engenho | which image, network and proof a cloud's machines start with |
| Environment | engenho | one whole environment, its end, and whether it is airgapped; it comes with its maker's chart and not with the binary |

## Kept

Each is held by a test of the same name.

| layer | 🟢 promise |
|---|---|
| truth | A write that changes nothing makes no history. |
| truth | It starts above every number it may have given, also when it came back before from the same copy, and a uid is made of its number. |
| truth | Two systems that make the same object at the same number make two uids, once each has said who it is. What was made before that keeps the uid it has. |
| truth | A write costs what it changes, however much the store holds. A store may still be kept as one image, where that is asked for. |
| truth | In every order of answers, elections and writes among three members, it votes for nobody before it is filled again. |
| truth | It is open only while the other speaks, heals from any state, and no old word holds it. |
| truth | Git gives what was declared, a copy gives the rest, and the key of one holder opens both. Who holds it stands beside the copies. A machine that lacks the key begins no other system. |
| truth | Every stored kind says how it comes back after a loss. |
| truth | A second node can join, follow and write through the leader. |
| truth | An engenho told to join a system over a fabric that reaches none says so instead of running alone in silence. |
| truth | Writes a second, delay, memory, disk and time to start, at a thousand, ten thousand and a hundred thousand objects. Every later size is chosen from these. |
| truth | `store-size` measures both forms and fails past a limit: bytes written for each write, memory for each object, and wide limits on time. |
| truth | Where a node asks for it, each object is its own record on disk. The whole state in one piece is still the default. |
| truth | What is asked and what is seen differ inside one object, and a node's lease differs from a leader's. A status that cannot be seen again is told apart from one that can. |
| truth | The quorum commits a ceiling, numbers under it are given from memory, and a new leader starts above it. |
| truth | A job that finished, a volume that was bound, an outside id; and a status that allows an act, such as a disruption budget. |
| truth | Its address, its kubelet port and its size. Lost, they cut its pods off from the others. |
| truth | A write that failed is made again, and later it looks whether its address is still there. A node that was deleted is not made again. |
| truth | The number was safe, but its memory holds what the store no longer does. |
| truth | A node's lease is light. A leader's lease is a decision, and is kept. |
| truth | It has not heard yet, which is not the same as silence. |
| truth | Load, readiness and conditions are told, and told again after a loss. A kept write on the same object carries what it was made on. |
| truth | It is light, with an hour to live. |
| truth | Its definition carries `engenho.io/status-seen-again`: `all`, or `all but` the fields that are facts. Strict until its owner says so. |
| truth | `runtime.kept_classes` names heartbeats, events, statuses or custom statuses, and `runtime.light_room` turns the whole way off. |
| truth | Clients write, read and watch while links are cut and leaders change. Each write has its own number, so every answer can be checked against the order the members ended with. |
| truth | The others may have chosen a new one. Its lease is counted from the append it sent, and ends before theirs. The judge found this. |
| truth | The judged runs also stop members and start them on the disk they had. A member that just started votes for nobody until the lease it may owe is over. |
| truth | It slept while another was chosen, and still believes that it leads. The judged runs make a member stand still in the middle of its work. |
| truth | A leader counts its lease on a clock that nobody sets and that goes on while the machine sleeps, so a lease may end early and never late. |
| truth | A renewal counts from the moment it was seen, so a node whose clock is years off is well while it renews, and lost once it is silent. |
| truth | The judged runs give one member at a time a disk that is older, empty, torn or full. It asks the others whom they follow, is filled by that leader, and votes again only then. Two such members at once, or one while the leader is gone, may lose what only they held. |
| truth | The judged runs hold four engenhos and three seats. One is let go, forgets everything and stands outside, and another takes its seat, under the same faults. |
| truth | A judge that never says no proves nothing. |
| judgement | One copy of each cluster loop acts at a time. |
| judgement | A pod no node can take says so, in the condition a scaler reads. |
| judgement | A cordoned node takes no new pod, and the reason is the true one. |
| hands | A daemon that starts again takes over what the runtime recorded for the pod, and then judges what the pod names. A ConfigMap that is gone holds back a container that starts, not one that runs. |
| judgement | A node that holds no network policy says so and runs the pod. One that carries `kakoi.pleme.io/network` starts only where its network is enforced, whatever the node enforces otherwise. |
| hands | Where `networking.native_pods` is `own`, a native pod has an interface, ports and an address of its own, out of its node's range, and keeps them while engenho starts again. The setting starts as `host`. |
| hands | Where `networking.policy` is `enforce`, the rules of a pod with a network of its own are in the kernel before its first program runs, and follow the policies, pods and namespaces afterwards. Rules that somebody else empties or adds to are written again, and the log says so. The setting starts as `computed`, and then the policy says that nothing holds it. |
| truth | A name is a way out: what is asked reaches whoever answers. A pod that may send only to the system is refused every name that is not the system's, and a pod whose network is not its machine's does not see the machine's own name sockets. |
| truth | Where the setting says so, the CNI plugins that the machine's own file names make the interface of a native pod and give its address, and the same plugins take it away. Without such a file the pod does not start and says why. |
| truth | The settings, the option of the module, the value of the chart and the spec are compared, name by name. |
| judgement | What a pod needs is read from its image, never written by hand. |
| judgement | A silent node is told as unknown, once, where everyone can see it. |
| faces | A disruption budget stops an eviction and is named in the refusal. |
| faces | Secrets are sealed on disk and still readable after a restart. |
| hands | The daemon can be replaced while its pods run on, where a node asks for that. |
| truth | A delete says whether it goes first, goes behind, or stays; a node may only log it while it is brought across. |
| truth | It is told who asks by engenho alone, under a certificate no other caller can hold; a group engenho serves itself cannot be given away. |
| truth | The connection is taken over at both ends, and its bytes go both ways unread; the caller's token stays here. |
| truth | The OpenAPI documents hold them beside engenho's own, which has the last word on a name; custom kinds have theirs too. |
| truth | Its versions are one set of objects, each kept once; a version that cannot be converted is refused and never relabelled. |
| truth | Whoever writes, a controller too; a node may only log what one would have said while it is brought across. |
| truth | And about a scale, an eviction and a token: what is written or opened under an object is put to the guards whose rules name that part. |
| truth | `ValidatingAdmissionPolicy`, judged in the process; a warning reaches whoever asked. |
| truth | A `MutatingAdmissionPolicy`, before the webhooks are asked: merged as an apply merges, or a JSON patch. |
| truth | What the kubelet, the scheduler and the controllers write into one is put to it, under upstream's names for them. |
| hands | With less than the declared room left on its disk, what makes or grows an object is refused by name, and a person is told before that. |
| hands | The mesh is in it, off until a config names the system and where to bind. |
| hands | Each writes against the version it read, so the second is refused and looks again. |
| truth | Affinity, spread and gates are judged by whoever places a pod, and a rule nobody can read refuses every node by name. |
| engenho | It makes its own keys and shows one claim, which one machine can use; a member that holds the system's key signs for it, and what was signed is kept. |
| engenho | One that was let in by a claim is a full member: what was written before it came, at it, and at another reads alike at both. |
| engenho | The key they are signed with is one for the system, and a machine is told it when it is let in. |
| engenho | `runtime.native_accounts` names the range. An engenho in a container has fewer accounts than a whole machine. |
| engenho | `hostUsers: false` on a machine that names ids for it in `runtime.native_users`. It needs no root grant, and stays enclosed. |
| engenho | One that carries `kakoi.pleme.io/resources: divide` and has users of its own holds a tree below its limits, so an engenho inside it can limit its own pods. It can not raise what it was given. |
| engenho | Clients ask through the Kubernetes and the etcd door while each member is killed, stands still and hears nobody. Knossos, which we did not write, finds one order that explains every answer. |
| engenho | An engenho runs in a pod of another one, bounds its own pods and comes back after a kill. It answers as the same engenho does on a machine the builder makes. |
| engenho | Deleting its Node starts it: its pods go under their budgets, then its daemons, then its membership; it learns that it left, stops what still runs, and its key opens nothing again. |
| engenho | One of three is killed: the others take the next write and hold every one before it, a follower that has caught up takes its seat, and one more can be killed. |
| engenho | The leader gives them out: one while there are fewer than three members, three then, and five only where that is asked for. |
| engenho | The new voter has caught up before it is counted, and a leader that leaves names the next one, which leads before the old seat is gone. |
| engenho | Every machine of the older one is replaced by one of the newer, one by one, while a client writes: both take its writes, and none that was promised is lost. |
| engenho | The second follows and is given the one seat, and then the first goes. Asked to go while it is alone, it stays and serves. |
| engenho | The API reaches the kubelet of another machine over the mesh, where each has shown its key. A kubelet's port is open to its own machine alone. |
| engenho | One line of numbers behind every door. A member that is a moment behind the number it is given waits for it before it says anything. |
| engenho | One more is made, never one fewer, and an upgrade that stops half way is a whole system. The new machine names the one whose place it takes, and asks once. |
| engenho | Each node has its own range of addresses and routes to the others'. Nothing is wrapped, and a pod sees who asked it. |
| engenho | Every daemon answers from its own copy of the history. A name that is not the system's is asked of the machine's own resolver. |
| truth | It writes only the part it says, and only on what it read; a delete in between stands. |
| engenho | Its pods leave the Services when it falls silent and are placed elsewhere after the time each allows. One that must be alone under its name waits until the machine answers, or a person deletes its Node. A machine that comes back starts nothing before it has heard what is asked of it. |
| engenho | A delete marks the pod; its record, and with it its name, is free only when its containers have stopped. `--force` waits for no machine. |
| engenho | Its set starts another pod first and ends this one once enough others are ready; a pod a Service sends to still serves until every machine has heard, and its preStop hook ends before it is stopped. |
| engenho | Every machine of three is replaced in turn; reads, writes, a watch and requests to a Service from every machine go on through all of it, and the record of each is read at the end. |
| engenho | Three machines hear nothing of each other for longer than any lease lasts: none writes, none takes the silence for a goodbye, and afterwards they are the same members with the same seats. |
| engenho | The leader chooses on what is seen of each: in another place first, then no machine its cloud may take back, then the one longest ready. |
| engenho | The person names every other voter as gone for good, and one that answers makes it no. The others are shut out first, what may be lost is told, and one that comes back is told it was let go. |
| engenho | A machine told to be in another system is refused while the first still has it. That one lets it go, its pods end, and only a claim it has not used yet lets it in again. |
| engenho | Its store, its pods, its key and what its old system signed are set aside and kept, so nothing of one system is ever read as another's. |
| engenho | The key that service account tokens are signed with is changed before it goes, and the old one ends; its certificates end with its membership, and so does what it still reads. |
| engenho | Attach and detach are called. A disk that one machine may hold is given to the next only after the last says that nothing there mounts it, or is said to be off. |
| truth | Before each change outside the store a majority says that the number of the duty is still the newest, and the call carries it. Our own drivers refuse an older number; a driver we did not write cannot be made to. |
| truth | The disk says what its log needs of a reader. An engenho that reads less says which one wrote it, touches nothing and waits; it opens again once those entries are purged. |
| truth | It is read from a view of the disk that no write touches, in pieces, and the file that names them comes last. |
| truth | A machine with no store goes on from the newest whole copy, and gives no number twice; what came after the copy is lost. |
| truth | What was kept stays on the disk for a declared time, in a store of records. A kind with light writes lists again: what was told and never kept is gone. |
| truth | A machine with no network and one daemon serves the API and answers from its first pod, whose closure it carries. |
| truth | The public half of the founding key is declared once in the System named this and cannot be changed; the id is made from it alone. Any word is a type. |
| truth | Its edge says which machines may come in, by their key or by a label of their claim. What is only near is told nothing, and one that is refused is told why. |
| truth | The founding key signs which key speaks for the system and until when. engenho makes that key and says only its public half. |
| truth | Each names the other by its founding key and answers its questions, signed. The tie lasts as long as the answers come; without them it wears away. |
| truth | What is told is the whole list of what is offered: marked with `engenho.io/offered`, of a kind that both sides let, and made field by field. Of a service that is its ports. What is let out no longer is gone there at once. |
| truth | It is an `Offer`, named by our name for the neighbour, and says whose it is. When its maker is no longer heard it is old, and when the tie closes it goes. No service of ours follows from it. |
| truth | No kind that holds secrets can be offered, whatever both sides let and however it is marked, and its name is not told either. |
| truth | Each list has a number that only rises and is signed under the key that the founding key granted. One that was changed on the way, signed by another or older than the last is refused, and why is said at the neighbour. |
| truth | A late proof is a condition and a number while the tie is still open, with the time it will close. |
| truth | The id, the key, the proof and the shapes are looked at first, and the one refused is told why. Policies that share nothing make a tie with nothing in it, and it says so. |
| truth | Each side says what it reads, lets out and lets in, and both find the same terms by one rule. An old word changes nothing, and what is no longer let out ends at once. |
| truth | A system says its type in its hello. What a neighbour may be told is what is declared for it, else for its type, else for every type that is not named. |
| truth | Its hello, its key, its terms and its numbers go with its name. Named again it begins anew, and nothing it said before counts. |
| truth | What was agreed with it ends when its tie closes. Writes, pods and the other ties go on, since no vote is ever held between two systems. |
| truth | A write for a duty, or for the order of writes, says the number that was given with it, and is refused where writes are put in order once a newer one was given. No clock decides. |
| judgement | One that leaves gives its duties back and any other takes them; one that is not heard for a declared time loses them. Who is a member stays with whoever puts the writes in order. |
| truth | What members say of themselves goes from one to another by chance and is kept nowhere; a reader of the API never meets it. |
| truth | A member that says nothing keeps what it holds for as long as whoever puts the writes in order hears it. |
| engenho | Only a member is told a word, and only a member's word is passed on; one that left is spoken of no more. |
| truth | Each kept write leaves numbers for 64 light ones, once every member reads them. A whole system that stops at once loses the light ones it was not given time to write down. |
| truth | While machines are replaced, each member in turn loses one other and then all of them; every promised write is still there. |
| truth | Members say how much of the history they read; a leader writes no more than the oldest does, and once more is written an older one is given no place. |
| truth | A read of the newest asks the majority; any other carries its age, and says so in words once it is old. |
| hands | It shows every object, so only a certificate of this system whose holder may read everything comes through. |
| truth | The spec is read by people and checks, so it is no input of the binary. |
| truth | An object of its own holds each one, made only where none is, so the history says whose it is. |
| truth | `ResourceQuota` and `LimitRange`, however many write at once; the counts are corrected as things go. |
| truth | Those that may change an object are asked first, then its schema is checked, then those that judge. |
| truth | Callers wait in their own lines, by `FlowSchema` and `PriorityLevelConfiguration`; leases go first. |
| truth | For its status too; what was stored before its rule can still be changed elsewhere. |
| truth | A condition that has no answer refuses the request, unless the webhook says it may be done without. |
| truth | An object written in one version is shown in the version the rules name, and what the webhook changes is converted back. |
| truth | Every request asks whether both are still there; a node may only log it while it is brought across. |
| hands | `nix:x86_64-linux=<closure>,aarch64-darwin=<closure>`: a node takes its own, and one that has none is passed over. |
| hands | A closure that cannot be had is named, never waited for in silence. |
| whole | What ships is known by name, and drafts stay out of it. |
| makers | What carries the words of a system to its neighbours is a pod, installed by its chart. Its account may watch neighbours and write what they say, and nothing else; what it writes is believed by its signature alone. Nothing of it is in engenho, which goes on without it. |
| makers | A system listens at one place, hears those it named and holds one word for each of them. Nowhere is there a list of all. Counted in a world of 5 systems and in one of 60, it is the same. |
| makers | One declaration raises a namespace with its limits and its programs. Each carries the mark of the environment and is owned by it, and what stood there under the same name is not touched. When the one object goes, all of it goes. |
| makers | What was declared and what was seen go in as text, and the next steps come out; the program is loaded with nothing it may reach. The same facts give the same steps through a whole life. |
| makers | It is installed as any chart is, and its kind comes with it. When it is taken away engenho starts again, the environment still answers, and deleting the one object still takes all of it along. No environment code is in the daemon. |
| makers | It is stopped after every write in turn, the answer lost each time. Another goes on, and the states, the things made and the end are the same. |
| makers | Memory, machines and hours are added up from the declaration. One that needs more is told which limit it would pass, and nothing is made. What it costs waits for a place that has a price. |
| makers | The time is written on its namespace, and engenho deletes a namespace whose time has passed. `controllers.namespace_ends` turns that off. |
| makers | Its pods reach each other and nobody else, and nobody else reaches them. A name of another namespace is not there for them, and with their own account they read nothing of it. The chart's `edge` turns that off, and where no kernel holds the policies the environment says so. |
| makers | The declaration alone turns it on, and its namespace then says `engenho.io/airgap: closed`. Its pods get roads to what is in the system and to nothing else, and no policy opens more to them than their own namespace. A node that cannot keep that starts none of them, and nothing is started before a kernel holds the edge. |
| makers | One pod tries every road first, and each pod tries them again from where it stands before its own program runs. A road that answers, or refuses, is open: the environment says which, and nothing in it starts. The chart's `airgap.roads` says which roads there are; with none, the environment says that nobody tried. |
| makers | A pod inside answers before a road is tried, and where it is not heard nothing starts. Roads that were found shut are tried again by the maker, whom nothing closes: one that is shut there too is named by the environment, or is waited for when the chart's `airgap.unshown` is `wait`. |
| makers | When the time in the chart's `airgap.againSeconds` has passed, a new pod inside tries the roads again and the maker asks for every pod from outside. What closes the environment is read at each look. An open road, a pod that is reached, or rules that are not the declared ones are told, and what the environment holds goes on. |
| makers | It is gone when its mark was found nowhere, twice. It says which kinds it looked for and how many are left, and the whole API is read to check that. |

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
| makers | programs that ask engenho as any client does, and ship in no daemon | engenho-environment, engenho-bus | ground, seams |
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
| [docs/CNI-CSI-PROGRAMME.md](../docs/CNI-CSI-PROGRAMME.md) | says what was measured on its day | both plugin contracts built; attaching a pod is not called |
| [docs/CONSISTENCY-FABRIC.md](../docs/CONSISTENCY-FABRIC.md) | says what is wanted | a tier for each resource; only the strong one runs |
| [docs/CONTROL-PLANE.md](../docs/CONTROL-PLANE.md) | says what the code does | managing the daemon itself |
| [docs/DEVELOPMENT.md](../docs/DEVELOPMENT.md) | says what the code does | how a change is made, tried and landed |
| [docs/DISTRIBUTED.md](../docs/DISTRIBUTED.md) | says what is wanted | revoada: roles that move; linked by no shipped binary |
| [docs/ENGENHO-LOCAL-FAST-BRINGUP.md](../docs/ENGENHO-LOCAL-FAST-BRINGUP.md) | says what was measured on its day | why an early local cluster was slow to start |
| [docs/EVERY-NODE-ONE-CLUSTER.md](../docs/EVERY-NODE-ONE-CLUSTER.md) | says what is wanted | one cluster of every node; the mesh and the learner's join are built behind a feature |
| [docs/FABRIC.md](../docs/FABRIC.md) | is fenced off | NATS inside one system, decided against; between systems it is packaged, see the spec |
| [docs/FLEET-DESIGN.md](../docs/FLEET-DESIGN.md) | says what is wanted | classes of state, leased roles, placement, and the node as a release |
| [docs/IMPROVEMENT-DELTA.md](../docs/IMPROVEMENT-DELTA.md) | says what was measured on its day | what changed against the plan |
| [docs/IMPROVEMENT-PLAN.md](../docs/IMPROVEMENT-PLAN.md) | says what was measured on its day | defects by class at one commit, and the order to end them |
| [docs/JOINING.md](../docs/JOINING.md) | says what the code does | how a machine is let into a system, what it is trusted with, and how it leaves |
| [docs/K9S-CONFORMANCE.md](../docs/K9S-CONFORMANCE.md) | says what the code does | what k9s asks and what answers |
| [docs/LEAN.md](../docs/LEAN.md) | says what is wanted | what engenho owns and what it composes |
| [docs/LOCAL-BRINGUP.md](../docs/LOCAL-BRINGUP.md) | says what the code does | one node on this machine |
| [docs/M0-ROADMAP.md](../docs/M0-ROADMAP.md) | says what was measured on its day | the kinds, generated |
| [docs/MANY-FACES.md](../docs/MANY-FACES.md) | says what is wanted | one truth under several APIs |
| [docs/NATIVE-GITOPS.md](../docs/NATIVE-GITOPS.md) | says what the code does | the Flux kinds served, and which are reconciled |
| [docs/NETWORK.md](../docs/NETWORK.md) | says what the code does | how a pod reaches another, finds it by name, and what the network must do for it |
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
