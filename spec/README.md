# engenho's spec

🟢 **engenho is developed here.** Change the spec first. Then bring the code to agree.

```mermaid
flowchart LR
  you([you and an agent talk]) --> spec["spec/shiyou<br/>layers · promises · owed · claims"]
  spec -->|render.b| map["MAP.md<br/>the whole spec as one page"]
  spec --> check{"check.b<br/>do they agree?"}
  code["crates · tests · docs"] --> check
  check -->|yes| done([build the next thing owed])
  check -->|no| you
```

| What | Where |
|---|---|
| engenho as a whole | [`shiyou/shiyou.b`](shiyou/shiyou.b) |
| The autonomous system: what lives in it, its edge, joining, splitting, speaking | [`shiyou/system/system.b`](shiyou/system/system.b) |
| Its riskiest rules, run in every order | [`model.b`](model.b) |
| Growing: what is owed and in which order, and machines in a cloud | [`shiyou/scale/scale.b`](shiyou/scale/scale.b) |
| All of it as one page | [`MAP.md`](MAP.md) |
| Why, with numbers and sources | [`EVIDENCE.md`](EVIDENCE.md) |
| The control API of a running daemon | [`engenho-control.openapi.yaml`](engenho-control.openapi.yaml) |

## The loop

| Step | Do | Proof |
|---|---|---|
| 1 | `nix run .#spec-check`. If a line is printed, settle it first | `the spec and the code agree` |
| 2 | Edit `spec/shiyou` | its own tests |
| 3 | `nix run .#spec-render` | the `spec` flake check |
| 4 | Write the code, with a test named as the spec names it | step 1 again |

## What the check compares

| The spec says | The code shows | Told when |
|---|---|---|
| `layers` | workspace members, and what each uses | a crate is unknown, or uses one its layer may not hear |
| `promises` | test names, in Rust and blue | no test holds a promise |
| `owed` | test names | a debt is already paid, or waits for one not yet owed |
| `claims` | the source text | the code changed and the claim is no longer so |
| `chapters` | the files in `docs/` | a document has no standing, or is gone |
| `carriers` | the `StateClass` enum | a class of state has no way to travel |
| `changes`, `speech` | `owed` and `promises` | a change or a message between systems has no test to hold it |
| `machine`, `member`, `meeting`, `rings`, `sources` | each other | a state has no way out, a ring is written from inside, a verb is not declared |

⚠️ Neither side wins by itself. A line from the check is a question for the operator.
⚠️ A held promise means a test has that name. It does not mean the test is good.
