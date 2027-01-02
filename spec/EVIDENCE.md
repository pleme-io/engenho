---
kind: receipt
---
# Why the spec says what it says

What was measured, what was read, and what is a guess. Read on 2026-12-25.

🟢 measured here · 📖 read in the source or the cloud's own pages · ⚠️ guess, to be measured

## Where engenho stands

```mermaid
flowchart LR
  one["🟢 one node<br/>serves, schedules, runs pods"] --> two["🔴 two nodes<br/>built behind a feature, not shipped"]
  two --> cloud["🔴 cloud machines<br/>nothing asks for one"]
```

The list is `claims` in the spec, checked against the source each time.

## Choices, and what each rests on

| Choice | Rests on | |
|---|---|---|
| Every machine in a system is an equal member | The operator, 2026-12-25: autonomous systems | 🟢 decided |
| Gossip stays inside one system, and so does the one etcd | The operator, 2026-12-27. What has a version number is history; what has none is gossip. Past the edge there are only news and calls | 🟢 decided |
| Silence never empties a store; a system that came back asks first | Found by a second reader, then by the [model](model.b): a copy that asks but keeps its old number still makes two homes | 🟢 modelled, not built |
| Where a system ends is declared; it joins any number of others, each with its own id and type | The operator, 2026-12-25 | 🟢 decided |
| Equal members, few votes at a time | A voter that comes and goes puts the majority at risk, so voters are elected, and a short-lived machine scores low ([EVERY-NODE §4](../docs/EVERY-NODE-ONE-CLUSTER.md)) | 📖 |
| ⚠️ The price of equality | Every machine holds the whole history, so its disk and its traffic grow with the system. Not measured | ⚠️ |
| Systems bound by packaged change capture, NATS and Vector | The operator, 2026-12-27. A pod reads engenho through its API, so no bus code enters the binary, and one system alone still needs no bus | 🟢 decided |
| A quorum for each kind, not an owner for each object | Kubernetes 1.35 orders two versions of one kind as numbers ([KEP-5504](https://github.com/kubernetes/enhancements/blob/master/keps/sig-api-machinery/5504-comparable-resource-version/README.md)); a number that names its owner cannot be ordered so | 📖, ❓ for the operator |
| A namespace is known by its maker and its name | No two systems have to agree on a name, so there may be any number of systems. A short name is always the local one | ⚠️ our design |
| Every hold has a number that rises, and what acts looks at it | A lease alone does not stop a holder that wakes up late; a [fencing number](https://hackernoon.com/building-distributed-leases-with-consensus-heartbeats-and-fencing-tokens) checked where the change is made does. ⚠️ Kubernetes' own leases do not promise it | 📖 |
| Names are local, and a long name is a walk of them | [SDSI](https://people.csail.mit.edu/rivest/pubs/RL96.ver-1.1.html) (Rivest and Lampson): systems are known by their keys, each names others for itself, and no list of all is needed | 📖 |
| News is never passed on by a third system | Passing on makes every system's table grow with all systems, and lets news go round. A walk asks for what is far, when it is wanted | ⚠️ our design |
| A split is a new system and many handovers | A quorum that is cut in two is the case raft cannot make safe; a handover is small, and the [model](model.b) tries it in every order | 🟢 modelled, not built |
| The bus holds no truth | JetStream says stored before it is on disk, and flushes every two minutes by default; [Jepsen](https://jepsen.io/analyses/nats-2.12.1) lost acknowledged writes to one power failure | 📖 |
| Extension calls before many systems | Admission webhooks, aggregation and conversion are stored and never called | 🟢 read in the code |
| Decisions in raft, the rest in gossip | A lost claim buys a machine twice; a lost price costs one more question | 📖 |
| NATS and Vector outside, optional | A server every node needs is a second daemon (IMPROVEMENT-PLAN §5.1) | 📖 |
| Our own stopped machines, not a warm pool | A [warm pool](https://docs.aws.amazon.com/autoscaling/ec2/userguide/ec2-auto-scaling-warm-pools.html) takes no spot and no weights, and gives an Auto Scaling group a say beside our solver | 📖 |
| Instant fleets for buying | [One attempt, and an answer for each machine](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/instant-fleet.html). ⚠️ Deleting the fleet ends its machines | 📖 |
| Sleeping with memory saved is off | [Hibernation](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/hibernating-prerequisites.html) needs under 150 GiB and an encrypted root, and does not list NixOS | 📖 |
| Proof of the image is possible | [Attestable AMIs](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/attestable-ami.html) support NixOS on both architectures | 📖 |
| Notices are hints | AWS sends the interruption notice on a best-effort basis | 📖 |
| Ask in batches, and wait between | [RunInstances and StartInstances: 5 at once, then 2 a second](https://docs.aws.amazon.com/ec2/latest/devguide/ec2-api-throttling.html) | 📖 |
| Environments are raised by a pod on engenho | The operator, 2026-12-29. No environment code enters the binary, and the same maker is used for a namespace, a machine and a cloud | 🟢 decided |
| An airgap must be enforced before it can be proven | engenho works a `NetworkPolicy` out and installs nothing ([SECURITY](../docs/SECURITY.md), root 4), so a group of pods cannot be closed today. One pod alone can: with no network declared it gets an empty one, on Linux | 🟢 read in the code |
| Closed by there being no road, and tried besides | A try finds only the roads it tries; a missing gateway stops the ones nobody thought of | ⚠️ our design |
| A closed road counts only if something else answered | A dead network looks the same as a closed one | ⚠️ our design |
| A machine inside a machine can be tried on our builder | Its kernel allows it, read on 2026-12-29; and a test already starts a whole engenho with no network card | 🟢 measured |
| The rules of a gap have a number | The [model](model.b) finds a gap that opened and shut between two tries, and no try sees it. ⚠️ nftables is said to keep such a number; to be read before it is built on | 🟢 modelled, not built |
| The end is written before the thing is made, and taken away after it | The [model](model.b): any other order leaves a machine that nothing ends, when its maker is lost at the wrong moment | 🟢 modelled, not built |
| Breathe works here unchanged | It already [mints `NodeClaim`s](https://github.com/pleme-io/breathe) on Karpenter; its auction crate has the seam and no general implementation | 🟢 read in its code |
| No gap needs spare room first | Two minutes' notice against about 45 s for a k3s node to be ready, before any pod starts; the rebalance signal may come earlier, or not at all | 📖 |
| ⚠️ One copy on one disk has a gap | The disk must leave one machine before it joins another | 📖 |
| Karpenter's kinds as the face | Pools written for it exist already, and [CapacityBuffer](https://karpenter.sh/docs/concepts/capacitybuffers/) is shared by several scalers | 📖 |
| Need younger than a machine's arrival buys nothing twice | On another cluster, 42 machines were started in 3 hours to hold 4 | 🟢 |

## Numbers

| What | Value | |
|---|---|---|
| A k3s node on EC2, from start to ready | 43 to 48 s | 🟢 not engenho |
| engenho on EC2, from launch to first pod | unknown | 🔴 first debt after the image |
| Ready times in `sources`, limits in `machine` | first settings | ⚠️ |
| Grow at 85, shrink at 70, aim at 80 | breathe's settings, in use | 📖 |

### One store, by how much it holds

Measured on 2026-12-27 by `checks.x86_64-linux.store-size`: one voter, objects
of about 1.2 KB, 32 threads, a ZFS disk that honours a flush, one run each.

| | 1,000 | 10,000 | 100,000 |
|---|---|---|---|
| Writes a second, 64 writers | 612 | 395 | 🔴 61 |
| One write, middle | 1.5 ms | 1.5 ms | 🟢 1.6 ms |
| One write, slowest of a hundred | 8 ms | 61 ms | 🔴 1,082 ms |
| Read one | 6 µs | 9 µs | 🟢 12 µs |
| List all | 10 ms | 101 ms | 1,238 ms |
| Memory, at its peak | 140 MiB | 909 MiB | 🔴 4,497 MiB |
| Disk | 129 MiB | 296 MiB | 278 MiB |
| Time to start | 0.05 s | 0.4 s | 4.2 s |

A single write stays quick. The waits come from the applied image: the whole
state, written again on every 64th apply under the lock every write needs
(`engenho-store/src/fjall_store.rs`, `apply`). 64 writes for each stall of about
a second is the 61 writes a second measured. The cause is read from the code and
fits that number; it is not profiled.

The image now rests nineteen times what it cost to write. Same check, same
machine, same day, one run each, at 100,000 objects:

| | Every 64 writes | Resting |
|---|---|---|
| Writes a second, 64 writers | 61 | 🟢 650 |
| One write, slowest of a hundred | 1,082 ms | 🟢 8 ms |
| One write, slowest of all 256 | 1,618 ms | 🔴 1,685 ms |
| Memory, at its peak | 4,497 MiB | 🔴 4,248 MiB |

The stall is rarer, not shorter: it ends when one change writes one change to
disk. The time to start is after a clean stop; after a crash a large store has
more of its log to apply again, and that is not measured.

A store can now keep one record for each object (`runtime.store_shape: records`,
the default since 2027-01-01). Both forms, one after the other on the same machine and day,
one run each, at 100,000 objects, by `store-size` and `store-size-records`:

| | `image`, the default then | `records` |
|---|---|---|
| Writes a second, 64 writers | 626 | 596 |
| One write, slowest of a hundred | 1.9 ms | 3.2 ms |
| One write, slowest of all 256 | 🔴 1,700 ms | 🟢 5 ms |
| Memory, at its peak | 4,386 MiB | 🔴 4,086 MiB |
| Disk | 267 MiB | 203 MiB |
| Time to start | 4.2 s | 2.8 s |

The stall is gone and the delay no longer grows with the store: the slowest write
is 5 to 6 ms at every size. Memory is not better, because the whole state is
still held in it.

What the log let go stays on the disk as marks of what was removed: 400 MB after
101 days on one node. They are not packed away by hand, because the library
(`lsm-tree` 2.10.4, major compaction) drops the mark and may keep what it
removed. Its own packing does that only from 2.5 TB in one level.

#### A voter that fell far behind

Its missing log is gone, so it is sent the whole state, and making that holds
every write. Measured on 2026-12-28 by the same two checks: three voters in one
process on one disk, one writer, one run each. The slowest write in each phase:

| | `image`, the default then | `records` |
|---|---|---|
| 10,000 objects, the voter is missing | 175 ms | 🟢 13 ms |
| 10,000 objects, it catches up | 213 ms | 🟢 57 ms |
| 10,000 objects, all present | 247 ms | 🟢 14 ms |
| 50,000 objects, the voter is missing | 🔴 971 ms | 🟢 20 ms |
| 50,000 objects, it catches up | 🔴 1,075 ms | 341 ms |
| 50,000 objects, all present | 🔴 1,063 ms | 🟢 33 ms |

With `records` the pause comes only while the voter is given the state, and it
grows with the store. A voter that is only missing causes none. The voter caught
up in 0.8 s and 2.4 s with `records`, and in 1.0 s and 3.0 s with `image`. A
network between the voters is not measured.

## Beside this

[FLEET-DESIGN](../docs/FLEET-DESIGN.md) · [EVERY-NODE-ONE-CLUSTER](../docs/EVERY-NODE-ONE-CLUSTER.md) · [IMPROVEMENT-PLAN](../docs/IMPROVEMENT-PLAN.md) · back to [the spec](README.md)

## The small protocols, in every order

"Each small protocol is tried in every order" was one debt and is now its parts. Coming back after a lost disk and a
tie between two systems run today, so their own code is walked (`engenho-store/src/comeback.rs`,
`engenho-runtime/src/tie.rs`, on `engenho-store/src/testing/walk.rs`). Handing over and splitting are not built, so the
model walks them (`spec/model.b`), and their debts stay: "a handover cut at any point leaves one home" and "a system is
split by handing over and its quorum is never cut". Each walk also runs broken rules and must find what they lose.
