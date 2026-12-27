@moduledoc """
engenho's spec written as a page: `blue run spec/render.b` writes `spec/MAP.md`, and a test holds the page to the spec. `SPEC_ROOT` names another checkout.

    row(["a", "b"]) #=> "| a | b |"
"""

use("jisho", [:keys])
use("retsu", %i[first flat_map size])
use("shiyou", %i[chapters claims law layers name promises standings])

use(
  "shiyou/scale",
  %i[
    birth
    carriers
    cloud
    clouds
    decided
    faces
    grounds
    identity
    image
    inception
    laws
    machine
    owed
    questions
    rings
    rungs
    settings
    sources
    systems
    triggers
  ]
)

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

def drawn(lines)
  append(["```mermaid"], lines, ["```", ""])
end

def words(xs)
  join(map((x) -> to_s(x), xs), ", ")
end

def bullets(xs)
  append(map((x) -> "- #{x}", xs), [""])
end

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

def systems_drawn()
  drawn(
    [
      "flowchart LR",
      "  subgraph one[\"one system, type region\"]",
      "    a((member)) --- b((member)) --- c((speaker)) --- a",
      "  end",
      "  subgraph two[\"another system, type site\"]",
      "    d((speaker)) --- e((member)) --- f((member)) --- d",
      "  end",
      "  subgraph more[\"any number more, of any type\"]",
      "    g((speaker))",
      "  end",
      "  c <-. gossip at the border .-> d",
      "  c <-.-> g",
      "  d <-.-> g"
    ]
  )
end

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

def begun()
  append(
    section(
      "Inception",
      "From nothing to two engenhos that know each other. A step leans on nothing a later one brings."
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
      "Systems",
      "Every machine in a system is an equal member. Systems gossip only at their borders."
    ),
    systems_drawn,
    table(
      ["", "is", "members", "decides", "never"],
      map(
        fn(k)
          s = get(systems, k)
          [to_s(k), s[:is], s[:members], s[:decides], s[:never]]
        end,
        keys(systems)
      )
    ),
    section(
      "Who a system is",
      "Its owner declares where it ends. It says these to each neighbour."
    ),
    table(
      ["", "is", "changes"],
      map(
        fn(k)
          i = get(identity, k)
          [to_s(k), i[:is], i[:changes]]
        end,
        keys(identity)
      )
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
          words(image[:formats]),
          words(image[:architectures]),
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
      "How state moves",
      "Only the quorum may stop a decision. Every other loss only slows things."
    ),
    table(
      ["carrier", "is", "carries", "if it is lost"],
      map(
        (c) -> [to_s(c[:name]), c[:is], words(c[:carries]), c[:loss]],
        carriers
      )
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
        (k) -> [to_s(k[:name]), k[:says], k[:starts_as], words(k[:moves])],
        settings
      )
    ),
    section("Laws of growing", "In the order they win."),
    bullets(laws),
    section(
      "What a cloud must answer",
      "Built in this order: #{words(map((c) -> c[:name], clouds))}."
    ),
    table(%w[verb means], map((k) -> [to_s(k), get(cloud, k)], keys(cloud))),
    section("What a person writes", "Kinds the world knows."),
    table(%w[kind from says], map((f) -> [f[:kind], f[:from], f[:says]], faces))
  )
end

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
        (l) -> [to_s(l[:name]), l[:gives], words(l[:parts]), words(l[:hears])],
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
  "#{join(append(top, work, scaling, whole), line_break)}"
end

def main()
  write_file(path_join(getenv("SPEC_ROOT", "."), "spec/MAP.md"), page)
end

test "the map says what the spec says"
  assert read_file(path_join(getenv("SPEC_ROOT", "."), "spec/MAP.md")) == page
end
