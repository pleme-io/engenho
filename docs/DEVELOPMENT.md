---
kind: howto
watches:
  - tools/gate.b
checked: 2027-01-01
seal: 3cef4facc842
---
# How engenho is changed

🟢 One road, the same for every change. Nothing is compiled on a laptop, and `main` moves only through the gate.

```mermaid
flowchart LR
  spec["1 spec<br/>name the promise"] --> code["2 code<br/>and a test of that name"]
  code --> push["3 push a branch<br/>commit, format, lock"]
  push --> shape["shape"] --> compile["compile"] --> tests["tests"] & store["store"] & containers["containers"]
  tests & store & containers --> cost["cost"] --> land["4 land<br/>main moves"] --> fleet["5 the fleet's pin<br/>one node first"]
  shape & compile & tests & store & containers -. "❌ fix, new commit" .-> code
```

| Stage | Run | It answers |
|---|---|---|
| shape | `./tools/gate.b shape` | do the options, the spec, the lock and the tools agree? |
| compile | `./tools/gate.b compile` | does every program that ships build? Every error of every crate at once |
| tests | `./tools/gate.b tests` | does every test pass? |
| store | `./tools/gate.b store` | does the store hold under faults? |
| containers | `./tools/gate.b containers` | do whole engenhos do it, on the kernel of the builder? |
| cost | `./tools/gate.b cost` | what does a write cost? Measured with no other stage beside it |
| land | `./tools/gate.b land` | all of the above, then `main` moves |
| nightly | `./tools/gate.b nightly` | does the store hold under faults for long and with many objects, and do whole machines? |

`./tools/gate.b STAGE [REV] [BUILDERS] [CORES]`, with the blue every node has. `nix run .#gate` is the same program where there is none. It builds a pushed commit on a builder and writes the whole log to the path it prints. A stage that passed for a commit answers at once the next time. A change to the kubelet or a runtime also runs `machines`. The stage `containers` is whole engenhos on the kernel of the builder, whose nix needs `auto-allocate-uids` and the system feature `uid-range`. BUILDER is a list, `a,b`. Nothing says in advance who does what: each builder is asked for its idle threads, its free memory and how many already wait there, a stage goes where there is most room and takes what is idle there, and `tests`, `store` and `containers` run at the same time. A builder whose door counts memory (`sentinela hold`) is told what the stage needs and lets it in when that is free; after 15 minutes at the door the stage goes to another. A build runs on its own on the builder, so a line that drops is taken up again and the build goes on.

| It says | It means | Do |
|---|---|---|
| ✅ | it holds at this commit | go on |
| ❌ | the change is wrong; the lines below it say where | fix, commit, push, run the stage again |
| ⚠️ | the builder was not reached, or it killed the build | nothing is known; look at its memory, name the other builder, or give fewer cores |

## One promise, from owed to running

```mermaid
flowchart LR
  owed["⚪ owed"] -->|"a test of its name<br/>passes"| kept["🟢 kept"]
  kept -->|gate land| landed["🟢 on main"]
  landed -->|"a node's pin moves"| running["🟢 running"]
  running -->|"seen on that node"| proven["✅ delivered"]
```

| Ask | Run |
|---|---|
| what can be built now, and how much waits behind it? | `./tools/gate.b next [RUNG]` |
| do the spec and the code agree? | `./tools/gate.b check` |
| which promises does a machine not have yet? | `./tools/gate.b lacks REV`, with the commit it runs |

Take the debt that opens the most, unless a machine needs another one sooner. One debt is one commit: the test first, seen red, then the code, then the spec. A promise is **delivered** when it was seen on a machine, not when `main` has it: say what was looked at.

## The five steps

1. **Spec.** Take the first of `./tools/gate.b next`, or add a debt. All of them: [`spec/MAP.md`](../spec/MAP.md).
2. **Code.** The test has exactly the debt's name. In the same commit the debt becomes a promise ([`spec/README.md`](../spec/README.md)), and a gap that upstream Kubernetes does not have gets its row in [`QUALIFICATION.md`](QUALIFICATION.md). New behaviour has a knob, and the knob is in `nix/typed-config.nix` too.
3. **Push.** `cargo fmt --all`; after a change of `Cargo.toml` or `Cargo.lock`, `gen build .`. Work is pushed on a branch, never held on a local `main`.
4. **Land.** After each change run `compile`; it takes minutes and `tests` takes the better part of an hour. Land after a few changes, not after twenty: errors hide behind each other, and a stack nobody has tested is not progress.
5. **Fleet.** The nix repo moves its pin, one node before the rest. A new refusal goes out as `audit` first; the logs are read, and then it is enforced.

## What went wrong before this was written

| What happened | What holds now |
|---|---|
| Twenty commits were written on top of each other before one was compiled | `compile` is its own stage, and answers in minutes |
| An error in one crate hid the errors of the next | `compile` keeps going and prints them all |
| A build killed for memory read as a failed test | ⚠️ is not ❌ |
| An edit of the spec rebuilt the daemon | each crate is built from its own files |
| The steps lived in one person's scratch folder | `tools/gate.b`, with tests of its own |

Down: [`tools/gate.b`](../tools/gate.b). Across: [`CI-PIPELINE.md`](CI-PIPELINE.md), [`QUALIFICATION.md`](QUALIFICATION.md).
