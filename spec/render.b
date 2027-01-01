@moduledoc """
engenho's spec written as a page: `blue run spec/render.b` writes `spec/MAP.md`, and a test holds the page to the spec. `SPEC_ROOT` names another checkout.

    row(["a", "b"]) #=> "| a | b |"
"""

use("jisho", [:keys])
use("retsu", %i[first flat_map size])
use("shiyou", %i[chapters claims law layers name promises standings])

use(
  "shiyou/environment",
  %i[
    airgap
    declaration
    faults
    hands
    limits
    made_of
    places
    record
    road
    rules
    shows
    states
    tries
  ]
)

use("shiyou/plan", %i[before_real of_wave only_real waves])

use(
  "shiyou/scale",
  %i[
    birth
    cloud
    clouds
    decided
    faces
    grounds
    image
    laws
    machine
    owed
    questions
    rings
    rungs
    settings
    sources
    triggers
    wiring
  ]
)

use(
  "shiyou/system",
  %i[
    changes
    costs
    duties
    edge
    envelope
    glossary
    holds
    identity
    inception
    lives
    meeting
    reaches
    roads
    stream
    terms
    tie
    ties
    walk
  ]
)

use("shiyou/words", %i[borrowed shared twins])

@doc """
row: one line of a table.

    row(["a"]) #=> "| a |"
"""
def row(cells)
  "| #{join(cells, " | ")} |"
end

@doc """
table: a heading row, its rule, and the rows.

    table(["a"], [["1"]]) #=> ["| a |", "|---|", "| 1 |", ""]
"""
def table(head, rows)
  append(
    [row(head), "|#{join(map((_h) -> "---", head), "|")}|"],
    map(row, rows),
    [""]
  )
end

@doc """
section: A heading with one line under it.

    section("A", "b") #=> ["## A", "", "b", ""]
"""
def section(title, says)
  ["## #{title}", "", says, ""]
end

@doc """
mark: one of two signs.

    mark(true, "y", "n") #=> "y"
"""
def mark(when_true, yes, no)
  if when_true
    yes
  else
    no
  end
end

@doc """
drawn: Lines as a Mermaid picture.

    drawn(["a"]) #=> ["```mermaid", "a", "```", ""]
"""
def drawn(lines)
  append(["```mermaid"], lines, ["```", ""])
end

@doc """
in_words: A list as a person reads it.

    in_words([:a, :b]) #=> "a, b"
"""
def in_words(xs)
  join(map((x) -> to_s(x), xs), ", ")
end

@doc """
bullets: A list as bullets.

    bullets(["a"]) #=> ["- a", ""]
"""
def bullets(xs)
  append(map((x) -> "- #{x}", xs), [""])
end

@doc """
rings_drawn: The rings, from the innermost out.
"""
def rings_drawn()
  drawn(
    append(
      ["flowchart LR"],
      map(
        (r) -> "  #{to_s(r[:name])}[\"#{to_s(r[:name])}<br/>#{r[:holds]}\"]",
        rings
      ),
      ["  #{join(map((r) -> to_s(r[:name]), rings), " --> ")}"]
    )
  )
end

@doc """
systems_drawn: Systems that are tied and one that is not.
"""
def systems_drawn()
  drawn(
    [
      "flowchart LR",
      "  subgraph one[\"one system: one history\"]",
      "    a((seat)) --- b((seat)) --- c((seat)) --- a",
      "    a -.-> f((follows))",
      "    f -.-> g((follows))",
      "  end",
      "  subgraph two[\"another system: its own history\"]",
      "    d((the one seat))",
      "  end",
      "  subgraph three[\"and another, for ever\"]",
      "    e((the one seat))",
      "  end",
      "  one <-- \"a tie: each names the other\" --> two",
      "  two <-- \"a tie\" --> three",
      "  one -. \"no tie: found by a walk of names\" .-> three"
    ]
  )
end

@doc """
road_drawn: The rungs still owed, with an arrow where one waits for another.
"""
def road_drawn()
  rung_of = (n) -> first(filter((o) -> o[:name] == n, owed))[:rung]
  steps = distinct(
    flat_map(
      owed,
      fn(o)
        map(
          (r) -> "  #{to_s(r)} --> #{to_s(o[:rung])}",
          filter((r) -> r != o[:rung], map(rung_of, o[:after]))
        )
      end
    )
  )
  counted = (r) -> size(filter((o) -> o[:rung] == r, owed))
  drawn(
    append(
      ["flowchart TD"],
      map(
        fn(r)
          "  #{to_s(r[:name])}[\"#{to_s(r[:name])} · #{counted(r[:name])}<br/>#{r[:gives]}\"]"
        end,
        rungs
      ),
      steps
    )
  )
end

@doc """
machine_drawn: The life of a machine.
"""
def machine_drawn()
  drawn(
    append(
      ["stateDiagram-v2", "  [*] --> wanted"],
      flat_map(
        machine,
        (s) -> map((n) -> "  #{to_s(s[:name])} --> #{to_s(n)}", s[:next])
      ),
      ["  gone --> [*]"]
    )
  )
end

@doc """
begun: The chapter on how two systems begin.
"""
def begun()
  append(
    section(
      "Inception",
      "From nothing to two systems that know each other. A step leans on nothing a later one brings."
    ),
    drawn(
      [
        "flowchart LR",
        "  #{join(map((i) -> to_s(i[:name]), inception), " --> ")}"
      ]
    ),
    table(
      %w[step does needs proof],
      map((i) -> [to_s(i[:name]), i[:does], i[:needs], i[:proof]], inception)
    )
  )
end

@doc """
top: The head of the map: its counts, its rings and its laws.
"""
def top()
  append(
    [
      "# #{name}: the map",
      "",
      "Rendered from `spec/shiyou` by `blue run spec/render.b`. Do not edit it: change the spec.",
      "",
      "| 🟢 kept | ⚪ owed | 🔴 in the way today | ❓ for the operator |",
      "|---|---|---|---|",
      "| #{size(promises)} | #{size(owed)} | #{size(claims)} | #{size(questions)} |",
      ""
    ],
    rings_drawn,
    bullets(law)
  )
end

@doc """
asked: the section of open questions, or nothing when there is none.

    asked([]) #=> []
"""
def asked(open)
  if open == []
    []
  else
    append(
      section("For the operator", "Built as written until answered."),
      table(
        ["❓", "built as", "against"],
        map((q) -> [q[:asks], q[:built_as], q[:against]], open)
      )
    )
  end
end

@doc """
life_drawn: The life of a thing as its states and the ways between them.
"""
def life_drawn(states, start)
  drawn(
    append(
      ["stateDiagram-v2", "  [*] --> #{to_s(start)}"],
      flat_map(
        states,
        (s) -> map((n) -> "  #{to_s(s[:name])} --> #{to_s(n)}", s[:next])
      )
    )
  )
end

@doc """
meeting_drawn: How two systems meet, message by message.
"""
def meeting_drawn()
  drawn(
    [
      "sequenceDiagram",
      "  participant one",
      "  participant two",
      "  Note over one,two: each has named the other by its founding key",
      "  one->>two: who I am, what I read, question A",
      "  two->>one: who I am, what I read, question B, answer to A",
      "  Note over one: the terms fit and A is answered: open",
      "  one->>two: answer to B, question C",
      "  Note over two: open",
      "  loop every minute",
      "    one->>two: answer, and a new question",
      "    two->>one: answer, and a new question",
      "  end",
      "  Note over one,two: no fresh answer: quiet, closing, apart, each side by its own clock"
    ]
  )
end

@doc """
system_told: The chapter on systems: their words, what they hold, and how they are tied.
"""
def system_told()
  append(
    section(
      "Words",
      "Each has one meaning. An object is what is true, a hold is who may change it, a stream is how others learn of it."
    ),
    table(
      ["word", "is", "Kubernetes says", "not"],
      map(
        (w) -> [w[:word], w[:is], w[:kubernetes], in_words(w[:instead_of])],
        glossary
      )
    ),
    section(
      "Where our words end",
      "A word has one meaning inside an edge. What crosses it is translated in one named place."
    ),
    table(
      ["from outside", "theirs wins", "held side by side in"],
      map((o) -> [o[:from], o[:wins], o[:held]], borrowed)
    ),
    table(
      ["one word in two parts", "means in both"],
      map((s) -> [to_s(s[:word]), s[:means]], shared)
    ),
    table(
      ["types with the same cases", "stand", "because"],
      map(
        fn(t)
          [
            join(t[:names], ", "),
            mark(
              t[:stands] == :owed,
              "🔴 one name owed",
              "✅ #{to_s(t[:stands])}"
            ),
            t[:why]
          ]
        end,
        twins
      )
    ),
    section(
      "Systems",
      "Inside one there is one history. Between two there is only a tie."
    ),
    systems_drawn,
    table(
      ["", "is", "changes"],
      map(
        (k) -> [to_s(k), get(identity, k)[:is], get(identity, k)[:changes]],
        %i[id key type name]
      )
    ),
    section(
      "Inside a system",
      "Every engenho carries every part. How many do a duty at once is all that differs."
    ),
    table(
      ["duty", "does", "done by", "layer"],
      map(
        (d) -> [to_s(d[:name]), d[:does], counted_as(d[:by]), to_s(d[:layer])],
        duties
      )
    ),
    section(
      "What is held",
      "One rule for all: whoever is asked to act refuses a number lower than it has seen."
    ),
    table(
      ["what", "holder", "given by", "until", "when the holder is quiet"],
      map(
        fn(h)
          [h[:what], to_s(h[:holder]), h[:given_by], h[:until], h[:silent]]
        end,
        holds
      )
    ),
    section(
      "Where the one etcd ends",
      "What has a version number is in the history of one system. What has none is gossip, and it ends at the same edge."
    ),
    reach_drawn,
    table(
      ["", "is", "in the history", "between", "promises", "is never"],
      map(
        fn(r)
          [
            to_s(r[:name]),
            r[:is],
            mark(r[:in_history], "✅", "➖"),
            to_s(r[:between]),
            r[:promises],
            r[:never]
          ]
        end,
        reaches
      )
    ),
    section(
      "A tie",
      "One life, for an engenho and its system and for two systems. Each side keeps its own view."
    ),
    life_drawn(tie, :apart),
    table(
      ["state", "means", "within", "then", "an engenho", "a neighbour"],
      map(
        fn(s)
          [
            to_s(s[:name]),
            s[:says],
            s[:within] or "for good",
            to_s(s[:late] or ""),
            get(ties[:engenho], s[:name]),
            get(ties[:neighbour], s[:name])
          ]
        end,
        tie
      )
    ),
    section(
      "How two systems meet, and stay met",
      "A tie is proven once to begin and proven again for as long as it lasts. Without a fresh proof it wears away by itself."
    ),
    meeting_drawn,
    table(
      ["step", "does", "proves", "when it fails", "held by"],
      map(
        fn(m)
          [to_s(m[:name]), m[:does], m[:proves], m[:unless], in_words(m[:held])]
        end,
        meeting
      )
    ),
    section(
      "What they settle",
      "Both work it out by the same rule from the same two words. Nobody votes and nobody decides for the other."
    ),
    table(
      ["term", "each says", "agreed", "otherwise", "held by"],
      map(
        fn(t)
          [
            to_s(t[:name]),
            t[:each],
            t[:agreed],
            t[:otherwise],
            in_words(t[:held])
          ]
        end,
        terms
      )
    ),
    section(
      "What is told",
      "The same three things inside a system and between two, as Kubernetes tells anyone who watches; and a call."
    ),
    table(
      ["", "says", "Kubernetes says", "when lost"],
      map((m) -> [to_s(m[:name]), m[:says], m[:kubernetes], m[:lost]], stream)
    ),
    table(
      ["each carries", ""],
      map((k) -> [to_s(k), get(envelope, k)], %i[from number shape class sign])
    ),
    table(
      ["road", "is", "between", "may carry", "without it"],
      map(
        fn(r)
          [
            to_s(r[:name]),
            r[:is],
            to_s(r[:between]),
            in_words(r[:carries]),
            r[:loss]
          ]
        end,
        roads
      )
    ),
    section(
      "Finding any system",
      "A long name is a walk: each name is read by the system the last one led to."
    ),
    table(%w[rule so], map((w) -> [w[:rule], w[:so]], walk)),
    section(
      "The edge",
      "Who and what may be in a system is what it declares here, and nothing else."
    ),
    table(
      ["", "says", "starts as", "when it is changed"],
      map(
        (e) -> [to_s(e[:name]), e[:says], e[:starts_as], e[:when_changed]],
        edge
      )
    ),
    section(
      "What lives where",
      "Changed in one place only. A neighbour learns no more than the third column."
    ),
    table(
      ["what", "changed in", "a neighbour may learn", "goes to another system"],
      map((l) -> [l[:what], to_s(l[:in]), l[:told], l[:moves]], lives)
    ),
    section(
      "What may be done to systems",
      "Five changes are real. The rest are made of them, so they have no rule of their own."
    ),
    table(
      ["change", "does", "made of", "refused when", "stopped half way"],
      map(
        fn(c)
          [
            to_s(c[:name]),
            c[:does],
            in_words(c[:made_of]),
            c[:refused],
            c[:half]
          ]
        end,
        changes
      )
    ),
    section(
      "What it costs",
      "Nothing here grows with how many systems there are."
    ),
    table(
      ["what", "grows with", "bound by"],
      map((c) -> [c[:what], to_s(c[:grows_with]), c[:bound]], costs)
    )
  )
end

@doc """
reach_drawn: What is in a system's history and what is only gossip.
"""
def reach_drawn()
  drawn(
    [
      "flowchart LR",
      "  subgraph here[\"one system\"]",
      "    subgraph etcd[\"the history: looks like one etcd\"]",
      "      kept[\"kept: on most seats' disks\"] --- light[\"light: numbered in memory\"]",
      "    end",
      "    gossip([\"gossip: no number, decides nothing\"])",
      "    gossip -. \"a duty may look, then writes\" .-> etcd",
      "  end",
      "  subgraph there[\"a neighbour: its own history, its own gossip\"]",
      "    offer[\"offers: whose, and how old\"]",
      "  end",
      "  etcd -- \"news, told by its maker\" --> offer",
      "  there -- \"a call, answered by the home\" --> here"
    ]
  )
end

@doc """
counted_as: How many engenhos do a duty, in words.

    counted_as(:one) #=> "one"
"""
def counted_as(by)
  get(
    {
      every: "every engenho",
      seats: "one, three or five",
      one: "one",
      kind: "one for each kind",
      neighbour: "one for each neighbour"
    },
    by
  )
end

@doc """
planned: The chapter on the plan, wave by wave.
"""
def planned()
  append(
    section(
      "The plan",
      "Everything owed, in the order it is built. A wave ends when a person can see it. A real cloud is last, and a person is asked again before it."
    ),
    table(
      ["", "wave", "owes", "gives", "tried on", "what you see at the end"],
      map(
        fn(w)
          [
            mark(w[:name] == :real, "🔴", "⚪"),
            to_s(w[:name]),
            to_s(size(of_wave(w[:name], owed))),
            w[:gives],
            w[:on],
            w[:seen]
          ]
        end,
        waves
      )
    ),
    section("Before the first real machine", "All of these, in this order."),
    bullets(before_real),
    section(
      "What only a real cloud can answer",
      "Nothing else is left for it."
    ),
    bullets(only_real)
  )
end

@doc """
environments: The chapter on environments.
"""
def environments()
  append(
    section(
      "Environments",
      "One declaration raises a whole environment on an engenho that already runs. The same steps lead to a cloud, and only the last one is real."
    ),
    drawn(
      ["flowchart LR", "  #{join(map((r) -> to_s(r[:name]), road), " --> ")}"]
    ),
    table(
      %w[step does proof real],
      map(
        fn(r)
          [to_s(r[:name]), r[:does], r[:proof], mark(r[:real], "🔴 yes", "➖")]
        end,
        road
      )
    ),
    section("What is declared", "Only what it holds must be said."),
    table(
      ["part", "says", "starts as"],
      map((d) -> [to_s(d[:name]), d[:says], d[:starts_as]], declaration)
    ),
    section("Where it stands", "Built in this order."),
    table(
      ["place", "is", "closed by", "ended without its maker by"],
      map((p) -> [to_s(p[:name]), p[:is], p[:closed_by], p[:ended_by]], places)
    ),
    section("The life of an environment", "Every way ends in gone."),
    life_drawn(states, :wanted),
    table(
      %w[state means within],
      map((s) -> [to_s(s[:name]), s[:says], s[:within]], states)
    ),
    section(
      "The airgap",
      "Off until it is asked for. The first part keeps it; the others are how we know."
    ),
    table(
      %w[part does catches],
      map((a) -> [to_s(a[:name]), a[:does], a[:catches]], airgap)
    ),
    table(
      %w[try of must],
      map(
        fn(t)
          [
            to_s(t[:name]),
            t[:tries],
            mark(t[:must] == "answer", "✅ answer", "🔒 not answer")
          ]
        end,
        tries
      )
    ),
    bullets(limits),
    section("What it says of itself", "Seen, never asked."),
    table(%w[part says], map((s) -> [to_s(s[:name]), s[:says]], shows)),
    section(
      "What the maker does next",
      "The first line that fits wins. It is blue, and it touches nothing."
    ),
    table(
      %w[when does then],
      map((r) -> [r[:when], r[:does], r[:then]], rules)
    ),
    section(
      "The maker's hands",
      "The same words in every place, so the rules never ask where they are."
    ),
    table(
      ["hand", "does", "in a namespace", "in a machine", "in a cloud"],
      map(
        fn(h)
          [to_s(h[:name]), h[:does], h[:namespace], h[:machine], h[:cloud]]
        end,
        hands
      )
    ),
    section("What is done to it on purpose", "Each is a test."),
    table(["fault", "must follow"], map((f) -> [f[:name], f[:must]], faults)),
    section("One row of its record", "Chained by hash, and signed."),
    bullets(record),
    section("Built from", "What is there, and what the plan adds."),
    table(
      ["part", "🟢 has", "⚪ lacks"],
      map((m) -> [m[:part], m[:has], m[:lacks]], made_of)
    )
  )
end

@doc """
scaling: The chapter on growing: rings, machines and where room comes from.
"""
def scaling()
  append(
    section(
      "Rings",
      "One writer each, never from further in. An inner ring asks; it does not write outward."
    ),
    table(
      ["ring", "written by", "changed by asking for"],
      map((r) -> [to_s(r[:name]), r[:by], r[:asks]], rings)
    ),
    section(
      "Grounds",
      "Who owns the network a system stands on. All three are valid."
    ),
    table(
      ["ground", "is", "applied by", "engenho may", "starts", "ends"],
      map(
        (g) -> [to_s(g[:name]), g[:is], g[:by], g[:may], g[:starts], g[:ends]],
        grounds
      )
    ),
    section("The image", image[:source]),
    table(
      ["formats", "architectures", "first", "holds", "never holds"],
      [
        [
          in_words(image[:formats]),
          in_words(image[:architectures]),
          image[:first],
          join(image[:holds], "; "),
          join(image[:never], "; ")
        ]
      ]
    ),
    section("Joining", "A machine proves which claim it answers."),
    table(
      %w[proof is stops],
      map((b) -> [to_s(b[:proof]), b[:says], b[:stops]], birth)
    ),
    section(
      "The life of a machine",
      "Every state has a time limit and a way out. The limits are first settings, not measurements."
    ),
    machine_drawn,
    table(
      %w[state means within then],
      map(
        fn(s)
          [
            to_s(s[:name]),
            s[:says],
            s[:within] or "for good",
            if s[:late].nil?
              ""
            else
              to_s(s[:late])
            end
          ]
        end,
        machine
      )
    ),
    section("What asks for a machine", "Seven causes, one solver."),
    table(
      %w[trigger hears does],
      map((t) -> [to_s(t[:name]), t[:hears], t[:does]], triggers)
    ),
    section(
      "Where room comes from",
      "The cheapest that is ready in time wins. ⚠️ is a guess, 📏 a measurement."
    ),
    table(
      ["source", "is", "ready in", "costs while waiting", "on"],
      map(
        fn(s)
          [
            to_s(s[:name]),
            s[:is],
            "#{mark(s[:measured], "📏", "⚠️")} #{s[:ready]}",
            s[:costs],
            mark(s[:on], "✅", "➖")
          ]
        end,
        sources
      )
    ),
    section(
      "Settings",
      "Declared in git, held in memory. Each names everything a change is felt in."
    ),
    table(
      ["setting", "says", "starts as", "moves"],
      map(
        (k) -> [to_s(k[:name]), k[:says], k[:starts_as], in_words(k[:moves])],
        settings
      )
    ),
    section(
      "The network of a pod, as settings",
      "Every one starts as what a node does today."
    ),
    table(
      ["setting", "says", "may be", "starts as", "never"],
      map(
        fn(w)
          [
            to_s(w[:name]),
            w[:says],
            join(w[:ways], ", "),
            w[:starts_as],
            w[:never]
          ]
        end,
        wiring
      )
    ),
    section("Laws of growing", "In the order they win."),
    bullets(laws),
    section(
      "What a cloud must answer",
      "Built in this order: #{in_words(map((c) -> c[:name], clouds))}."
    ),
    table(%w[verb means], map((k) -> [to_s(k), get(cloud, k)], keys(cloud))),
    section("What a person writes", "Kinds the world knows."),
    table(%w[kind from says], map((f) -> [f[:kind], f[:from], f[:says]], faces))
  )
end

@doc """
work: The chapter on what is owed and what is in the way.
"""
def work()
  append(
    begun,
    section(
      "Owed",
      "In building order. The name is the test that will hold it. An arrow means a step waits for something in the other; steps with no arrow between them can be built side by side."
    ),
    road_drawn,
    flat_map(
      rungs,
      fn(r)
        append(
          ["### #{to_s(r[:name])}: #{r[:gives]}", ""],
          map(
            (o) -> "- ⚪ **#{o[:name]}**. #{o[:says]}",
            filter((o) -> o[:rung] == r[:name], owed)
          ),
          [""]
        )
      end
    ),
    section(
      "In the way today",
      "Read from the code. When the code changes, the check says so."
    ),
    table(
      ["🔴 today", "where", "ended by"],
      map((c) -> [c[:says], "`#{c[:file]}`", c[:ends]], claims)
    ),
    section("Decided", "By the operator, newest last."),
    bullets(decided),
    asked(questions)
  )
end

@doc """
whole: The chapter on what is kept, the layers and the documents.
"""
def whole()
  append(
    section("Kept", "Each is held by a test of the same name."),
    table(
      ["layer", "🟢 promise"],
      map((p) -> [to_s(p[:layer]), p[:says]], promises)
    ),
    section("Layers", "A crate may use its own layer and the ones it hears."),
    table(
      %w[layer gives crates hears],
      map(
        fn(l)
          [to_s(l[:name]), l[:gives], in_words(l[:parts]), in_words(l[:hears])]
        end,
        layers
      )
    ),
    section("Documents", "How far to believe each one."),
    table(
      %w[document it about],
      map(
        fn(d)
          said = get(chapters, d)
          ["[#{d}](../#{d})", get(standings, first(said)), said[1]]
        end,
        keys(chapters)
      )
    )
  )
end

@doc """
page: the whole map as text.

    starts_with?(page, "# engenho") #=> true
"""
def page()
  "#{join(append(top, planned, system_told, environments, work, scaling, whole), line_break)}"
end

@doc """
map_file: Where the map is written.
"""
def map_file()
  path_join(getenv("SPEC_ROOT", "."), "spec/MAP.md")
end

@doc """
main: Writes the map from the spec.
"""
def main()
  write_file(map_file, page)
end

test "the map says what the spec says"
  assert read_file(map_file) == page
end
