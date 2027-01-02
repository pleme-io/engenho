---
kind: howto
watches: engenho-runtime/src/tie.rs, engenho-runtime/tests/who_a_system_is.rs, engenho-runtime/tests/a_store_comes_back.rs, engenho-store/tests/copies.rs, engenho-store/tests/history_on_disk.rs
checked: 2027-01-02
seal: 9b9bd7812573
---
# How a machine is let into a system, and leaves it

A machine joins with one claim. It never holds the system's private key. It
leaves when its Node is deleted.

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

### Say who may come in

A claim is always needed. The edge says which claims, and which machines, are
enough. A machine that is only near is told nothing and asked nothing: two
systems may share a site, and one may span several.

```yaml
apiVersion: engenho.io/v1
kind: System
metadata: {name: this}
spec:
  edge:
    admits:                       # one entry that a machine meets is enough
      - key: sha256:3f1c…         # this machine
      - claimLabels: {rack: a}    # any machine, with a claim that has this label
```

| `admits` | Who comes in |
| --- | --- |
| is not there | any machine with an open claim |
| `[]` | ❌ nobody |
| has entries | whoever meets all of one entry |

| | |
| --- | --- |
| A machine is refused | ❌ `the edge of this system does not admit this machine, whose key is sha256:…`; its claim is not used up |
| The edge moves | ✅ who is a member stays one |
| A machine holds the system's CA key | ⚠️ the edge does not stop it: it could let itself in |

## Let one go

`kubectl delete node <name>`. The Node stays until the machine is out.

```mermaid
sequenceDiagram
  participant O as you
  participant L as the leader
  participant N as the machine
  O->>L: delete its Node
  L->>L: no new pods there
  L->>N: its pods go, as fast as their budgets allow
  L->>N: its daemons go last
  L->>L: whoever stays has a new token key; the old one ends
  L->>L: it is no member; its key is dropped; its Node is gone
  N->>L: am I still in?
  L-->>N: no
  N->>N: stop what still runs, write it down, end
```

| When | |
| --- | --- |
| A `ReplicaSet` owns a pod that serves | ✅ another is ready elsewhere before this one ends; after `runtime.pods_replaced_within_seconds` (120) it goes all the same |
| A Service sends to a pod that ends | ✅ it still serves for `runtime.pods_serve_on_seconds` (2), then its `preStop` hook has ended, then it stops; all inside its grace |
| A pod is alone under its name | ⚠️ a `StatefulSet`'s pod ends first and starts elsewhere after: two of one name never run |
| A budget holds a pod | ⏳ the Node stays, and `engenho.io/leaving-waits-for` on it says which pod |
| It votes | ✅ another takes its seat first |
| It alone holds the system's key | ⏳ it stays, and says so: no other could let a machine in |
| It is the whole system | ⏳ nothing is moved; it stays, and says so |
| It was off meanwhile | ✅ it asks when it is back, stops its pods and ends |
| It cannot reach anybody | ✅ it stays as it is: silence does not mean it was let go |
| It starts again | ❌ `this machine was let go by the system`; a claim it has not used yet lets it in as a new machine |

### Who does what for the whole system

The scheduler and the other controllers are duties. One member at a time has
each; `kubectl get leases -n kube-system` shows who (`engenho-<duty>`).

| When | |
| --- | --- |
| A duty is free | ✅ any member that stays takes it |
| Its member leaves | ✅ it gives the duty back at once |
| Its member is not heard for `runtime.duties_quiet_seconds` (15) | ✅ the leader takes it |
| That member is back and still works on | ❌ each of its writes says an older number and is refused |
| It asks a disk or a cloud for a change | ❌ a majority is asked first, and our drivers refuse an older number |
| `duties_quiet_seconds` is 0 | the leader has every duty |
| A member still runs an older engenho | the leader has every duty until all are new |

Who is a member (`leaving`, `seats`, `node-lifecycle`) stays with the leader.

### How each machine is

```bash
engenho ctl members list
```

It shows every member: whether it votes, whether it leads, and what it last said
of itself: its name, its engenho, its free memory, and how long ago that came
here. During an upgrade it shows which machine runs which version.

| Such a word | |
| --- | --- |
| goes | from member to member by chance, once every `runtime.gossip_seconds` (1; 0: never) |
| is an object, or has a version number | ❌ never; the API does not show it |
| takes a duty, a pod or a seat from a silent member | ❌ never; the history decides that |
| reaches another system | ❌ never |

### What it can still open

Whoever has the machine has every key that was on it.

| What it holds | After it left |
| --- | --- |
| Its own key for the mesh | ❌ opens nothing |
| The key that `ServiceAccount` tokens are signed with | ❌ changed: the members that stay get another one, the machine gets none |
| Tokens it was given or made | ❌ 401, from any member |
| Its administrator's certificate, and copies of its kubeconfig | ❌ 401: the certificate names its member (`OU=engenho:member:<id>`) |
| A watch or a log it reads | ❌ ends within 5 s |
| What it read while it was a member | ⚠️ it has that: change those secrets yourself |
| The system's CA key, where it held it | 🔴 it can sign anything. A machine let in by a claim never holds it. Else change the CA |

⚠️ Do not work with a copy of a machine's kubeconfig: it ends with the machine.
A person has a certificate of their own, signed by the system's CA with no
`OU`, or a token of a `ServiceAccount`.

The old token key stays good beside the new one for
`runtime.token_keys_overlap_seconds` (120), so that pods and clients take up new
tokens, and the machine waits for that before it goes. Pods get theirs at once.
⚠️ A token somebody made to last longer ends there too: make it again.

The key is changed in the same way once after an upgrade from an engenho that
did not write down who held it.

Proof: `a_machine_that_left_can_open_no_new_secret` in
`engenho/tests/joins_a_system.rs`.

## Move one to another system

A machine is in one system or in none.

| Step | |
| --- | --- |
| Tell it another system while the first still has it | ❌ `this machine belongs to the system "<first>"`; it starts nothing |
| `kubectl delete node <name>` in the first | ✅ seen off, as above |
| Give it the other's `name`, `seeds` and a claim, then start it | ✅ it is emptied, makes a new key and joins |
| What it held of the first | ✅ kept in `control/attic/left-a-system-<time>/`: store, pods' volumes, key, certificates |
| It lost power while it was emptied | ✅ the next start goes on with it |

Proof: `an_engenho_belongs_to_one_system_or_to_none` and
`an_engenho_with_an_old_history_is_emptied_before_it_is_let_in` in
`engenho/tests/joins_a_system.rs`.

## Lose one

A machine that falls silent is not asked anything. The system waits, because it
may still run.

| After | |
| --- | --- |
| 40 s without a word | 🔴 `node.kubernetes.io/unreachable` is put on its Node; its pods leave every Service |
| `runtime.pods_move_after_seconds` more (300), or what a pod's `tolerationSeconds` says | its pods are marked for deletion, and what may run anywhere is started elsewhere |
| It answers again | ✅ it stops the pods that were moved, then lets their records go |
| It never will: `kubectl delete node <name>` | ✅ your word that it is gone; what must be alone under its name (a `StatefulSet`'s pod) starts elsewhere |

❌ Do not delete the Node of a machine that still runs and cannot be reached: it
runs its pods until it hears that it was let go.

Proof: `a_machine_that_vanishes_gives_its_pods_back` and
`whoever_deletes_a_dead_machine_frees_what_only_it_could_run` in
`engenho/tests/joins_a_system.rs`.

## Lose most

Fewer than half of the voters are left, and the others are gone for good. The
system takes no write until a person says so, on one voter that is left:

```bash
engenho ctl runtime stop
engenho ctl reinit stand-alone --gone '["two","three"]'
engenho ctl runtime start
```

| | |
| --- | --- |
| Before it asks for your word | it tells what may be lost: everything the others agreed on after the revision it holds |
| A voter you did not name | ❌ refused, and it lists them |
| A voter that still answers | ❌ refused: stop it for good first |
| A voter that runs and cannot be reached | 🔴 nothing here can see it. Two systems go on until it hears this one |
| One that comes back later | ✅ it is told it was let go, stops its pods and ends |
| The old store | ✅ copied to `control/attic/stand_alone-<time>/` |
| After it | delete the Nodes of the others, then let new machines join |

Proof: `one_surviving_voter_is_made_the_whole_when_a_person_says_so` in
`engenho/tests/joins_a_system.rs`.

## Replace one

Give the new machine `cluster.shared.replaces: <node name of the old one>`. It
joins, and asks the old one to go once it can do what that one did.

```mermaid
sequenceDiagram
  participant N as the new machine
  participant L as the leader
  participant O as the old machine
  N->>L: joins, and holds the whole history
  N->>N: ready, and every daemon of the old one is ready here
  N->>L: delete the Node of the old one
  L->>O: seen off, as above
```

| When | |
| --- | --- |
| The new one is not ready, or cordoned | ⏳ both stay; `engenho.io/replacing-waits-for` on its Node says what it waits for |
| A daemon of the old one does not fit the new one | ⏳ the same; delete the old Node by hand to go on without it |
| Another machine is leaving | ⏳ one goes at a time |
| The new one dies on the way | ✅ the old one was not asked: the system is whole |
| The old one went | `engenho.io/replaced` on the new Node. A later machine of that name stays |

## Go back a version

Start the older engenho on the same store.

| What the store holds | |
| --- | --- |
| Nothing newer than it reads | ✅ it opens |
| A log entry it cannot read | ❌ it says which engenho wrote it, changes nothing and waits for that one |
| Such entries, all purged since | ✅ it opens |

⚠️ An engenho from before this rule does not look. It leaves out what it does
not know.

Proof: `an_older_store_opens_in_a_newer_engenho_and_a_step_back_is_refused_by_name`
in `engenho-store/src/on_disk.rs`.

## Watch across a restart

A store that keeps `records` writes what changed beside what is there, for
`runtime.history_kept_seconds` (300; 0: not at all).

| Who watched, after the engenho it asked starts again | |
| --- | --- |
| A kind that is always kept: Service, ConfigMap, Secret, a role, a claim | ✅ it goes on where it was |
| Any kind, where `light_room` is 0 | ✅ it goes on where it was |
| A kind with light writes: Pod, Node, a custom kind | it lists again: what was told and never kept is gone |
| Longer ago than the declared time, or more than 8192 changes | it lists again |
| A store that keeps one image | it lists again |

It never goes on over a gap: rows that do not reach the newest record are
dropped. Proof: `engenho-store/tests/history_on_disk.rs`.

## Come back from a copy

For the day every voter is gone. The leader takes a copy of the store while
writes go on, and puts it outside the system.

| Set | |
| --- | --- |
| `runtime.store_copies_to` | a directory on another machine or disk. Empty: no copy. Make it yourself: engenho does not, since a disk that is not mounted looks the same |
| `store_copy_every_seconds` (300) | what is written since the newest copy is what you lose |
| `store_copies_kept` (48) | the oldest go |
| `store_comes_back` (`true`) | a machine that has no store goes on from the newest copy |

| Keep, besides the copies | Without it |
| --- | --- |
| `store.keys` | ❌ the machine does not start: a Secret is sealed in the copy too |
| `pki` | ⚠️ it makes a new CA and new token keys: each client needs a new kubeconfig |

`runtime.store_keys_sealed_to` keeps both beside the copies, sealed to the holders you
name. Then you keep one key, and give its file to the new machine for that one start:
[RECOVERABLE-STATE.md](RECOVERABLE-STATE.md) § A machine is gone. Nobody is named by default.

| A machine with no store starts | |
| --- | --- |
| It has seeds | it joins them; no copy is read |
| There is a copy | ✅ it goes on from it, alone, and others join it. Its version numbers start 2³² above the copy's, so no number is given twice |
| The place is empty | it begins a new system |
| The place is not there, or its newest copy is not whole | ❌ it waits and says so. It does not begin a new system |
| It lost power while it came back | ✅ it begins again from the copy |

⚠️ Start one machine from the copies, never two: each would be a system.

Proof: `a_store_comes_back_from_its_copy_outside_the_system` in
`engenho-runtime/tests/a_store_comes_back.rs`, and `engenho-store/tests/copies.rs`.

## Say who a system is

A system has no id until a person declares it. Make its founding key once, on a
machine that is no member, and keep the private half away from all of them:

```bash
openssl genpkey -algorithm ed25519 -out founding.pem
openssl pkey -in founding.pem -pubout
```

```yaml
apiVersion: engenho.io/v1
kind: System
metadata: {name: this}
spec:
  foundingKey: MCowBQYDK2VwAyEA…   # the one line between the first and the last
  type: site
```

| | |
| --- | --- |
| `status.id` | the first 40 signs of the SHA-256 of the public key. Nobody hands it out |
| `foundingKey` | cannot be changed: another founding key is another system |
| `type` | any word, such as `site`, `region`, `edge` or `lab`. It may change and the id stays |
| `status.refused` | why there is no id |
| Another name than `this` | is refused |

### Give it the key it signs with

The founding key signs one thing: which key speaks for the system, and until
when. engenho makes that key itself and says its public half in `status.next`.

```bash
printf 'engenho.io/v1 signer\n%s\n%s\n%s\n' "$ID" "$NEXT" "$UNTIL" > grant
openssl pkeyutl -sign -rawin -inkey founding.pem -in grant | base64 | tr -d '\n'
```

```yaml
spec:
  signer:
    key: MCowBQYDK2VwAyEA…        # status.next
    until: "2027-06-01T00:00:00Z"  # refused from then on
    proof: …                       # what openssl printed
```

| | |
| --- | --- |
| Another key | sign the new `status.next` in the same way. The id stays |
| `status.signer` | the grant in use |
| `status.signerRefused` | why the declared one is not in use. A good one before it stays until it ends |
| Take one back early | grant the same key with an `until` that is past |
| The private half | in the Secret `system-signer` in `kube-system`, and nowhere else |

⚠️ Deleting `this` takes the declaration away, and it can then be declared with
another key. Who may do that is decided by access rules.

Proof: `a_system_is_known_by_an_id_made_from_its_founding_key_and_a_type_it_declares`
and `a_system_changes_its_signing_key_and_keeps_its_id` in
`engenho-runtime/tests/who_a_system_is.rs`.

## Become neighbours with another system

Two systems share no history. They are neighbours only when each names the
other, and only as long as each keeps proving it.

```mermaid
stateDiagram-v2
  [*] --> apart
  apart --> proving: its word fits what we declared
  proving --> open: it answered our question
  proving --> apart: no answer in 30 min
  open --> open: a new question every minute
  open --> quiet: no proof for 3 min
  quiet --> open: it answers again
  quiet --> closing: 5 min more
  closing --> apart: 15 min more
```

Each side declares the other, by the founding key its people gave you:

```yaml
apiVersion: engenho.io/v1
kind: Neighbour
metadata: {name: the-old-house}     # our name for it, nobody else sees it
spec:
  foundingKey: MCowBQYDK2VwAyEA…
  lets:                             # nothing, unless you say so
    out: [services, nodes]          # what we may tell it
    in: [events]                    # what we will hear from it
```

```mermaid
flowchart LR
  A["here<br/>out: services, nodes<br/>in: events"] --> T{{"both work out<br/>the same terms"}}
  B["there<br/>out: events, pods<br/>in: services"] --> T
  T --> G["here gives services<br/>there gives events"]
```

| | |
| --- | --- |
| `status.hello` | our signed word for it: what we can read, what we let out and in, a question, and the answer to its last question |
| `status.terms` | what both agreed: the newest shape both can read, what we give and what we take. Worked out again with every proof, and what we stop letting out ends at once |
| Condition `Fits` | see below |
| Carry it | put it in the other system as the `spec` of a `Hello` named by our id. A bus does this with nothing but the API; so can a person |
| Trust in the road | none. A changed, old or foreign word opens nothing |
| What proves a tie | an answer to our own question: it names us, holds its key and is alive |
| Which clock counts | ours, from when we asked. No two clocks have to agree |
| `status.tie.why` | why it is not open |
| Condition `Wears` | `True` once a proof is late, while the tie is still open: `kubectl wait --for=condition=Wears neighbour/the-old-house` |
| `/metrics` | `engenho_tie_state`, and when each tie was proven, warns and closes: alert on `time() > engenho_tie_warns_timestamp_seconds` |
| `spec.life` | how long each part lasts |

`lets` may also be said once for every system of a type. A neighbour with its
own `lets` keeps them.

```yaml
kind: System
metadata: {name: this}
spec:
  lets:
    - type: lab                     # a neighbour that says it is a lab
      out: [services, nodes]
    - out: [services]               # every other type, also one nobody here knows
```

⚠️ A system says its own type and anyone may say any. Give a type no more than
any neighbour may have.

| `Fits` | Reason | |
| --- | --- | --- |
| ✅ | `Agreed` | what is given and taken |
| ✅ | `NothingToTell` | proven, but one side lets out nothing the other lets in |
| ✅ | `NotProven` | its word fits, and it has not answered yet |
| ❌ | `Refused` | its word does not fit: the id, the key, the proof or the shapes. It is told why |
| ❌ | `RefusedThere` | it says that our word does not fit, and why |
| ➖ | `NotHeard` | there is no word to go by |

Delete the `Neighbour` and nothing of it stays: its hello, its key and its numbers
go with it. The word of a system nobody here named is kept for 30 minutes. One
founding key has one name here; a second is refused.

When a neighbour falls silent, what was agreed with it is withdrawn once the tie
closes. Writes, pods and the other ties go on: no vote is ever held between two
systems.

### Offer something to a neighbour

Label a Service `engenho.io/offered: "true"`. While the tie is open and both sides let
`services`, the neighbour sees it:

```
kubectl get offers
NAME                          FROM            KIND       NAMESPACE   NAME   STATE
the-old-house.services.shop.web   the-old-house   services   shop        web    fresh
```

| | |
| --- | --- |
| What is told | the ports of the Service. Its selector, address, labels and annotations stay here |
| `STATE` | `old` once the neighbour is not heard; gone when the tie closes |
| `status.news` of the `Neighbour` | our signed list, the number of theirs that is shown, and why a word of theirs was refused |
| Secrets | never, whatever both sides let |

engenho carries nothing by itself. The chart `engenho-bus` installs a pod that does, over
the NATS of each system:

```bash
helm install bus "$(nix build --print-out-paths .#engenho-bus-chart)" --set 'servers={nats://nats:4222}'
```

Its account may watch neighbours and write what they say, and nothing else. An offer is
shown here; nothing reaches the service yet.

Proof: `two_systems_are_neighbours_only_when_both_say_so` in
`engenho-runtime/tests/who_a_system_is.rs`, and the rules of a tie in
`engenho-runtime/src/tie.rs`.

## Who votes

Nobody is named a voter. The leader gives the seats out and moves them.

| Members | Seats | |
| --- | --- | --- |
| 1 or 2 | 1 | two would both have to run |
| 3 or more | 3 | any one may be lost |
| 5 or more, with `cluster.shared.seats: 5` | 5 | any two may be lost |

| When | |
| --- | --- |
| A follower is to vote | it has caught up first |
| Who comes first | one in a zone that has no seat (`topology.kubernetes.io/zone`), then one its cloud does not take back (`karpenter.sh/capacity-type: spot` and its like count against), then the one longest ready |
| A better one is there | it takes one seat, once it has been ready for 10 minutes |
| A voter is silent | the next follower takes its seat; with none, it keeps it |
| The leader leaves | it names a voter that has caught up, which leads first. Writes wait about a second: a voter chooses nobody new while the old leader may still count on it |
| Which ones vote now | `engenho.io/seat` on each Node: `votes` or `follows` |

## What a member is trusted with

⚠️ A member is a full member. It holds the whole history, and the key that
service account tokens are signed with. A claim is as strong as that: keep it
for minutes.

⚠️ Today only a machine with `ca_key_path` signs. If none is there when a
certificate ends, the machine keeps the old one and asks again.

Up: [the spec](../spec/MAP.md) § Joining. Across:
[EVERY-NODE-ONE-CLUSTER.md](EVERY-NODE-ONE-CLUSTER.md),
[CONTROL-PLANE.md](CONTROL-PLANE.md), [NETWORK.md](NETWORK.md).
