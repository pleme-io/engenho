@moduledoc """
engenho's spec held against engenho's code, both ways. `blue run spec/check.b` says where they part, one sentence each, and ends with status 1 when they do. `spec/render.b` writes what is read here as `spec/MAP.md`.

    root == "" #=> false
"""

use("jisho", [:keys])
use("junjo", [:sort])
use("moji", [:trim])
use("retsu", %i[first flat_map index_of is_empty last size])
use("ronri", [:any])

use("shiyou", %i[chapters claims layers promises standings])

use(
  "shiyou/environment",
  %i[airgap declaration faults hands places rests road states tries]
)

use("shiyou/plan", %i[unplanned waves])

use(
  "shiyou/scale",
  %i[cloud clouds ends machine owed rings rungs settings sources triggers]
)

use(
  "shiyou/system",
  %i[
    changes
    costs
    duties
    edge
    glossary
    holds
    identity
    lives
    meeting
    reaches
    roads
    stream
    terms
    tie
    tie_ends
    ties
    walk
  ]
)

use("shiyou/words", %i[shared twins])

use(
  "tsukiawase",
  %i[
    apart
    crossed
    disordered
    misshapen
    moved
    paid
    parts_of
    stuck
    tests_in
    unheld
    verdict
  ]
)

@doc """
root: the checkout that is read; `SPEC_ROOT` names another.

    root == "" #=> false
"""
def root()
  getenv("SPEC_ROOT", ".")
end

@doc """
at: A path inside the repository being checked.
"""
def at(path)
  path_join(root, path)
end

@doc """
quoted_in: Every quoted text in a line, in order.

    quoted_in("a \"b\" c") #=> ["b"]
"""
def quoted_in(text)
  parts = split(text, "\"")
  map((i) -> parts[i], filter((i) -> i % 2 == 1, range(0, size(parts))))
end

@doc """
members_in: the workspace members a root Cargo.toml lists.

    members_in("members = []") #=> []
"""
def members_in(text)
  quoted_in(first(split(split(text, "members = [")[1], "]")))
end

@doc """
uses_in: the engenho crates a manifest names as normal dependencies; the ones for tests and builds are not counted.

    uses_in("[package]") #=> []
"""
def uses_in(text)
  step = fn(acc, line)
    if starts_with?(line, "[")
      {
        on: ends_with?(line, "dependencies]") and
          not contains?(line, "dev-dep") and
          not contains?(line, "build-dep"),
        found: acc[:found]
      }
    elsif acc[:on] and starts_with?(line, "engenho")
      name = first(split(first(split(first(split(line, "=")), ".")), " "))
      {on: true, found: append(acc[:found], [name])}
    else
      acc
    end
  end
  distinct(
    reduce(step, {on: false, found: []}, split(text, line_break))[:found]
  )
end

@doc """
manifests: Each crate's name with its manifest.
"""
def manifests(names)
  map((n) -> [n, read_file(at("#{n}/Cargo.toml"))], names)
end

@doc """
sources_of: Every Rust and blue file under a directory.
"""
def sources_of(dir)
  filter((p) -> ends_with?(p, ".rs") or ends_with?(p, ".b"), walk_dir(at(dir)))
end

@doc """
nix_test: the test a file of `nix/tests` holds, which is its own name as a sentence.

    nix_test("nix/tests/a-door-shuts.nix") #=> "a door shuts"
"""
def nix_test(path)
  replace(replace(last(split(path, "/")), ".nix", ""), "-", " ")
end

@doc """
unrun: the tests of `nix/tests` that no stage of the gate runs, which are green because nobody asked them.

    unrun(["a/shuts.nix"], "shuts = import ./nix/tests/shuts.nix {", "other") #=> ["test shuts.nix is run by no stage of the gate"]
"""
def unrun(paths, flake, gate)
  runs = map(trim, split(gate, line_break))
  called = fn(file)
    map(
      (line) -> first(split(trim(line), " ")),
      filter(
        (line) -> contains?(line, "import ./nix/tests/#{file} "),
        split(flake, line_break)
      )
    )
  end
  map(
    (file) -> "test #{file} is run by no stage of the gate",
    filter(
      (file) -> not any((name) -> member?(name, runs), called(file)),
      map((path) -> last(split(path, "/")), paths)
    )
  )
end

@doc """
tests_of: The name of every test the repository has, in its crates, its tools and its machines.
"""
def tests_of(names)
  distinct(
    append(
      flat_map(
        append(names, ["tools"]),
        (n) -> flat_map(sources_of(n), (p) -> tests_in(p, read_file(p)))
      ),
      map(nix_test, walk_dir(at("nix/tests")))
    )
  )
end

@doc """
read_at: A file's text, or the text of every source under a directory.
"""
def read_at(path)
  if ends_with?(path, ".rs") or ends_with?(path, ".toml")
    read_file(at(path))
  else
    join(map((p) -> read_file(p), sources_of(path)), line_break)
  end
end

@doc """
texts_for: The text behind every claim, read once for each file.
"""
def texts_for(said)
  reduce(
    (acc, f) -> assoc(acc, f, read_at(f)),
    {},
    distinct(map((c) -> c[:file], said))
  )
end

@doc """
under_docs: Whether a document is in `docs/`.

    under_docs("docs/A.md") #=> true
"""
def under_docs(name)
  starts_with?(name, "docs/")
end

@doc """
documents: Every document that exists: the written ones outside `docs/`, and all inside it.
"""
def documents(written)
  append(
    filter((n) -> not under_docs(n) and path_exists(at(n)), written),
    map(
      (p) -> "docs/#{split(p, "/docs/")[1]}",
      filter((p) -> ends_with?(p, ".md"), walk_dir(at("docs")))
    )
  )
end

@doc """
classes_in: the variants of `StateClass`, read from its Rust source.

    classes_in("pub enum StateClass {}") #=> []
"""
def classes_in(text)
  body = first(
    split(split(text, "pub enum StateClass {")[1], join_lines(["", "}"]))
  )
  map(
    (l) -> replace(replace(l, " ", ""), ",", ""),
    filter(
      fn(l)
        ends_with?(l, ",") and not contains?(l, "//") and not contains?(l, "#")
      end,
      split(body, line_break)
    )
  )
end

@doc """
outside: the rings written from further in than they are.

    outside([{name: :a, writer: :b}, {name: :b, writer: :b}]) #=> ["ring a is written by b, which stands inside it"]
"""
def outside(all)
  names = map((r) -> r[:name], all)
  place = (n) -> index_of(names, n)
  map(
    fn(r)
      "ring #{to_s(r[:name])} is written by #{to_s(r[:writer])}, which stands inside it"
    end,
    filter((r) -> place(r[:writer]) > place(r[:name]), all)
  )
end

@doc """
unanswered: what names a thing that nothing declares.

    unanswered("source", "cloud verb", [{name: :spot, verbs: [:fly]}], :verbs, [:launch]) #=> ["source spot names the cloud verb fly, which is not declared"]
"""
def unanswered(kind, what, all, field, declared)
  flat_map(
    all,
    fn(x)
      map(
        fn(v)
          "#{kind} #{to_s(x[:name])} names the #{what} #{to_s(v)}, which is not declared"
        end,
        filter((v) -> not member?(v, declared), get(x, field))
      )
    end
  )
end

@doc """
listed: The rows with one field as a list of one.

    listed([{a: 1}], :a) #=> [{a: [1]}]
"""
def listed(all, field)
  map((x) -> assoc(x, field, [get(x, field)]), all)
end

@doc """
named: The rows with one of their fields as their name.

    named([{what: "x"}], :what) #=> [{what: "x", name: "x"}]
"""
def named(all, field)
  map((x) -> assoc(x, :name, get(x, field)), all)
end

@doc """
retired_in: the debts that use a word the spec has retired, with the word to use.

    retired_in([{word: "system", instead_of: ["cluster"]}], [{name: "a cluster grows", says: ""}]) #=> ["a cluster grows: the word is system, not cluster"]
"""
def retired_in(all, debts)
  flat_map(
    debts,
    fn(o)
      told = one_spaced(words_of([o[:name], o[:says]]))
      flat_map(
        all,
        fn(w)
          map(
            (old) -> "#{o[:name]}: the word is #{w[:word]}, not #{old}",
            filter((old) -> contains?(told, " #{old} "), w[:instead_of])
          )
        end
      )
    end
  )
end

@doc """
one_spaced: a text with one space before, after and between its words, so that a phrase is found whole.

    one_spaced("a  gap") #=> " a gap "
"""
def one_spaced(text)
  " #{join(filter((w) -> w != "", split(text, " ")), " ")} "
end

@doc """
rows_in: the words that stand alone on a line of a table in the spec, which is where a row begins.

    rows_in("[\n        :road,\n  :a, :b\n") #=> ["road"]
"""
def rows_in(text)
  alone = map((l) -> replace(l, " ", ""), split(text, line_break))
  map(
    (l) -> replace(replace(l, ":", ""), ",", ""),
    filter(
      fn(l)
        starts_with?(l, ":") and
          ends_with?(l, ",") and
          length(split(l, ",")) == 2
      end,
      alone
    )
  )
end

@doc """
tables_in: the words a part of the spec defines as a table.

    tables_in("def road()\nend") #=> ["road"]
"""
def tables_in(text)
  map(
    (l) -> replace(replace(l, "def ", ""), "()", ""),
    filter(
      (l) -> starts_with?(l, "def ") and ends_with?(l, "()"),
      split(text, line_break)
    )
  )
end

@doc """
homonyms: the words one part defines as a table and another uses for a row, when nobody said they mean the same. `parts` are the texts, `known` the words that are said to.

    homonyms(["def road()", "      :road,"], []) #=> ["the word road is a table in one part of the spec and a row in another: say in `shared` what it means in both, or choose another"]
    homonyms(["def road()", "      :road,"], [:road]) #=> []
    homonyms(["def road()", ""], [:road]) #=> ["the word road is said to be shared, and it is not"]
"""
def homonyms(parts, known)
  read = map((t) -> {tables: tables_in(t), rows: distinct(rows_in(t))}, parts)
  met = distinct(
    flat_map(
      read,
      fn(p)
        filter(
          fn(w)
            not member?(w, p[:rows]) and any((q) -> member?(w, q[:rows]), read)
          end,
          p[:tables]
        )
      end
    )
  )
  said = map(to_s, known)
  append(
    map(
      fn(w)
        "the word #{w} is a table in one part of the spec and a row in another: say in `shared` what it means in both, or choose another"
      end,
      filter((w) -> not member?(w, said), met)
    ),
    map(
      (w) -> "the word #{w} is said to be shared, and it is not",
      filter((w) -> not member?(w, met), said)
    )
  )
end

@doc """
capitals: The letters a type's name may start with.
"""
def capitals()
  split("A B C D E F G H I J K L M N O P Q R S T U V W X Y Z", " ")
end

@doc """
up_to: A text up to the first of the marks.

    up_to("a(b<c", ["(", "<"]) #=> "a"
"""
def up_to(text, marks)
  reduce((t, m) -> first(split(t, m)), text, marks)
end

@doc """
types_in: every type of a Rust text that is one of several cases, with its cases in order of the alphabet.

    types_in("\npub enum Way {\n    In,\n    Out(u8),\n}\n") #=> [{name: "Way", cases: "In Out"}]
"""
def types_in(text)
  map(
    fn(t)
      body = first(split(t, join_lines(["", "}"])))
      cases = filter(
        fn(l)
          starts_with?(l, "    ") and
            any((c) -> starts_with?(l, "    #{c}"), capitals)
        end,
        split(body, line_break)
      )
      {
        name: up_to(t, [" ", "{", "<"]),
        cases: join(
          sort(
            map(
              (l) -> up_to(replace(l, "    ", ""), ["(", " ", ",", "{"]),
              cases
            )
          ),
          " "
        )
      }
    end,
    drop(1, split(text, join_lines(["", "pub enum "])))
  )
end

@doc """
names_by_cases: The names of the types that have the same cases, under those cases.
"""
def names_by_cases(types)
  reduce(
    fn(acc, t)
      held = if member?(t[:cases], keys(acc))
        get(acc, t[:cases])
      else
        []
      end
      assoc(acc, t[:cases], append(held, [t[:name]]))
    end,
    {},
    types
  )
end

@doc """
twinned: the names of types that share all their cases, two cases at least.

    twinned([{name: "A", cases: "X Y"}, {name: "B", cases: "X Y"}, {name: "C", cases: "X"}]) #=> [["A", "B"]]
"""
def twinned(types)
  many = filter((t) -> contains?(t[:cases], " "), types)
  by = names_by_cases(many)
  filter((n) -> length(n) > 1, map((c) -> sort(get(by, c)), keys(by)))
end

@doc """
unlike: where the types that share their cases and those the spec knows of part.

    unlike([["A", "B"]], []) #=> ["the types A, B have the same cases: give them one name, or say in `twins` why there are two"]
    unlike([], [["A", "B"]]) #=> ["the types A, B are said to be twins, and they are not: take the row away"]
"""
def unlike(found, known)
  append(
    map(
      fn(n)
        "the types #{join(n, ", ")} have the same cases: give them one name, or say in `twins` why there are two"
      end,
      filter((n) -> not member?(n, known), found)
    ),
    map(
      fn(n)
        "the types #{join(n, ", ")} are said to be twins, and they are not: take the row away"
      end,
      filter((n) -> not member?(n, found), known)
    )
  )
end

@doc """
spec_parts: The text of every part of the spec but its words.
"""
def spec_parts()
  map(
    read_file,
    filter(
      (p) -> ends_with?(p, ".b") and not contains?(p, "/words/"),
      walk_dir(at("spec/shiyou"))
    )
  )
end

@doc """
types_of: Every type the crates write by hand.
"""
def types_of(names)
  flat_map(
    names,
    fn(n)
      flat_map(
        filter(
          fn(p)
            ends_with?(p, ".rs") and
              not contains?(p, "/tests/") and
              not contains?(p, "/generated_v1")
          end,
          sources_of(n)
        ),
        (p) -> types_in(read_file(p))
      )
    end
  )
end

@doc """
words_of: a row as plain words, with its marks gone.

    filter((w) -> w != "", split(words_of(["one, two"]), " ")) #=> ["one", "two"]
"""
def words_of(row)
  reduce(
    (t, mark) -> replace(t, mark, " "),
    "#{row}",
    [",", ".", ";", ":", "\"", "[", "]", "{", "}", "(", ")", "=>"]
  )
end

@doc """
unheld_rows: the rows that act and name no test at all.

    unheld_rows("hold", [{name: "a seat", held: []}]) #=> ["hold a seat is held by nothing"]
"""
def unheld_rows(kind, all)
  map(
    (x) -> "#{kind} #{to_s(x[:name])} is held by nothing",
    filter((x) -> x[:held] == [], all)
  )
end

@doc """
miscounted: the rungs whose count of debts is not the count written on them.

    miscounted([{name: :a, owes: 2}], [{rung: :a}]) #=> ["rung a owes 2 and the spec names 1"]
"""
def miscounted(steps, debts)
  flat_map(
    steps,
    fn(r)
      n = length(filter((o) -> o[:rung] == r[:name], debts))
      if n == r[:owes]
        []
      else
        ["rung #{to_s(r[:name])} owes #{r[:owes]} and the spec names #{n}"]
      end
    end
  )
end

@doc """
scale_drift: Every difference between the spec of growing and the code, its plan and its tests.
"""
def scale_drift()
  rung_names = map((r) -> r[:name], rungs)
  classes = classes_in(read_file(at("engenho-types/src/state_class.rs")))
  carried = distinct(flat_map(roads, (c) -> map((k) -> to_s(k), c[:carries])))
  owed_names = map((o) -> o[:name], owed)
  tested = append(owed_names, map((p) -> p[:name], promises))
  append(
    outside(rings),
    stuck(machine, ends),
    stuck(tie, tie_ends),
    stuck(states, rests),
    retired_in(glossary, owed),
    flat_map(
      [
        ["change", changes],
        ["hold", named(holds, :what)],
        ["told thing", stream],
        ["rule of a walk", named(walk, :rule)],
        ["duty", duties],
        ["part of the edge", edge],
        ["thing that lives", named(lives, :what)],
        ["way of knowing", reaches],
        ["step of a meeting", meeting],
        ["term", terms],
        ["road", roads],
        ["declared part", declaration],
        ["place", places],
        ["part of an airgap", airgap],
        ["try", tries],
        ["step abroad", road],
        ["hand", hands],
        ["fault", faults]
      ],
      fn(t)
        append(
          unanswered(t[0], "test", t[1], :held, tested),
          unheld_rows(t[0], t[1])
        )
      end
    ),
    unanswered(
      "duty",
      "layer",
      map((d) -> {name: d[:name], layer: [d[:layer]]}, duties),
      :layer,
      map((l) -> l[:name], layers)
    ),
    miscounted(rungs, owed),
    unplanned(owed),
    unanswered("wave", "rung", waves, :rungs, rung_names),
    retired_in(
      glossary,
      flat_map([identity, ties], (t) -> [{name: "a table", says: words_of(t)}])
    ),
    retired_in(
      glossary,
      map(
        (r) -> {name: "a row", says: words_of(r)},
        append(
          holds,
          duties,
          tie,
          meeting,
          terms,
          reaches,
          stream,
          roads,
          walk,
          edge,
          lives,
          changes,
          costs,
          declaration,
          places,
          states,
          airgap,
          tries,
          road,
          hands,
          faults
        )
      )
    ),
    apart("state class", carried, classes),
    unanswered("source", "cloud verb", sources, :verbs, keys(cloud)),
    unanswered("cloud", "cloud verb", clouds, :lacks, keys(cloud)),
    unanswered(
      "setting",
      "moving part",
      settings,
      :moves,
      map((x) -> x[:name], append(triggers, sources, machine))
    ),
    unanswered("debt", "rung", listed(owed, :rung), :rung, rung_names),
    unanswered(
      "claim",
      "debt",
      map((c) -> {name: c[:says], ends: [c[:ends]]}, claims),
      :ends,
      owed_names
    )
  )
end

@doc """
drift: every place the spec and the code part, as sentences.

    drift #=> []
"""
def drift()
  names = members_in(read_file(at("Cargo.toml")))
  uses = flat_map(manifests(names), (m) -> map((d) -> [m[0], d], uses_in(m[1])))
  tests = tests_of(names)
  written = keys(chapters)
  append(
    apart("crate", parts_of(layers), names),
    misshapen(layers),
    crossed(layers, uses, []),
    unheld(promises, tests),
    unrun(
      walk_dir(at("nix/tests")),
      read_file(at("flake.nix")),
      read_file(at("tools/gate.b"))
    ),
    paid(owed, tests),
    disordered(owed),
    moved(claims, texts_for(claims)),
    apart("document", written, documents(written)),
    unanswered(
      "document",
      "standing",
      map((d) -> {name: d, is: [first(get(chapters, d))]}, written),
      :is,
      keys(standings)
    ),
    homonyms(spec_parts, map((s) -> s[:word], shared)),
    unlike(twinned(types_of(names)), map((t) -> t[:names], twins)),
    scale_drift
  )
end

test "members are read from the root manifest"
  assert members_in(
    join_lines(["members = [", "  \"a\",", "  \"b\",", "]", "x = \"c\""])
  ) == %w[a b]
end

test "a test that no stage runs is found, by whatever name the flake gives it"
  flake = join_lines(
    [
      "  one-beside = import ./nix/tests/one.nix {",
      "  two = import ./nix/tests/two.nix {"
    ]
  )
  paths = %w[x/nix/tests/one.nix x/nix/tests/two.nix x/nix/tests/three.nix]
  assert unrun(paths, flake, join_lines(["  one-beside", "  two"])) ==
    ["test three.nix is run by no stage of the gate"]
  assert size(unrun(paths, flake, "  two-more")) == 3
end

test "a dependency for tests is no use of a crate"
  text = join_lines(
    [
      "[dependencies]",
      "engenho-a.workspace = true",
      "serde = \"1\"",
      "[dev-dependencies]",
      "engenho-b = 1"
    ]
  )
  assert uses_in(text) == ["engenho-a"]
end

test "classes are read without their comments"
  text = join_lines(
    [
      "pub enum StateClass {",
      "    /// A, b,",
      "    Declared,",
      "    Observed,",
      "}",
      "x,"
    ]
  )
  assert classes_in(text) == %w[Declared Observed]
end

test "a writer that stands inside its own ring is found"
  assert outside([{name: :a, writer: :a}, {name: :b, writer: :a}]) == []
  assert size(outside([{name: :a, writer: :b}, {name: :b, writer: :b}])) == 1
end

test "the spec and the code agree"
  assert drift == []
end

@doc """
status: what the check ends with: 0 when there is nothing to say.

    status([]) #=> 0
"""
def status(found)
  if is_empty(found)
    0
  else
    1
  end
end

@doc """
main: Compares the code with the spec, prints every difference, and exits by what it found.
"""
def main()
  found = drift
  write_stdout(unlines(verdict(found, owed)))
  exit_with(status(found))
end
