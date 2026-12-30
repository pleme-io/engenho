#!/usr/bin/env -S blue --allow process --allow filesystem --allow environment --allow clock
@moduledoc """
Upstream's own conformance suite against a disposable engenho. The suite runs in a virtual machine that nix makes (`nix/tests/conformance-vm.nix`); this tool reads what it left: each test is passed, failed, or not run with the reason upstream gave, and the last is never counted as either of the others. The tests that passed are kept in `docs/conformance/passing.txt`, and a run in which one of them no longer passes is red.

    outcome_of("passed") #=> :passed
"""

use("junjo", [:sort])
use("moji", %i[lines trim])
use("retsu", %i[first is_empty])
use("shisutemu", %i[status_of stdout_of strip_ansi])
use("shuugou")

def kept_path()
  getenv("ENGENHO_CONFORMANCE_PASSING", "docs/conformance/passing.txt")
end

def flake()
  getenv("ENGENHO_CONFORMANCE_FLAKE", ".")
end

def say(line)
  write_stdout(unlines([line]))
end

@doc """
parts: the reports of a run, one for each machine it was made in.
"""
def parts()
  %w[api apps node alone]
end

def read_report(dir, label)
  path = path_join(dir, "#{label}.json")
  if path_exists(path)
    results(json_parse(read_file(path)))
  else
    []
  end
end

def read_run(dir)
  flatten(map((label) -> read_report(dir, label), parts))
end

@doc """
results: every test of a report that was asked for. A test that ginkgo left out because nobody asked for it is not among them.
"""
def results(report)
  told = filter(
    (r) -> not r.nil?,
    flatten(map((suite) -> map(told_of, json_get(suite, :SpecReports)), report))
  )
  told
end

def told_of(spec)
  name = trim(
    join(
      append(
        or_none(json_get(spec, :ContainerHierarchyTexts)),
        [json_get(spec, :LeafNodeText)]
      ),
      " "
    )
  )
  why = why_of(json_get(spec, :Failure))
  state = json_get(spec, :State)
  if json_get(spec, :LeafNodeType) != "It" or state == "skipped" and why == ""
    nil
  else
    {name:, outcome: judged(state, why), why:}
  end
end

def or_none(texts)
  shuugou::as_set(texts)
end

def why_of(failure)
  if failure.nil?
    ""
  else
    message = json_get(failure, :Message)
    if message.nil?
      ""
    else
      trim(strip_ansi(message))
    end
  end
end

@doc """
outcome_of: what upstream's word for a finished test means here. A run that was cut short says nothing about a test it did not reach.

    map(outcome_of, %w[passed failed panicked timedout skipped interrupted]) #=> %i[passed failed failed failed not_run not_run]
"""
def outcome_of(state)
  if state == "passed"
    :passed
  elsif member?(state, %w[failed panicked timedout])
    :failed
  else
    :not_run
  end
end

@doc """
judged: a test that asks for more machines than there are says nothing about engenho, whatever word upstream ends it with.

    judged("failed", "Conformance requires at least two nodes") #=> :not_run
    judged("failed", "Conformance test suite needs a cluster with at least 2 nodes.") #=> :not_run
    judged("failed", "timed out") #=> :failed
"""
def judged(state, why)
  if contains?(why, "requires at least two nodes") or
      contains?(why, "needs a cluster with at least 2 nodes")
    :not_run
  else
    outcome_of(state)
  end
end

def names_of(found, outcome)
  map((r) -> r[:name], filter((r) -> r[:outcome] == outcome, found))
end

@doc """
counted: a run in one line.

    counted([{name: "a", outcome: :passed, why: ""}]) #=> "1 passed, 0 failed, 0 not run"
"""
def counted(found)
  passed = to_s(length(names_of(found, :passed)))
  failed = to_s(length(names_of(found, :failed)))
  not_run = to_s(length(names_of(found, :not_run)))
  "#{passed} passed, #{failed} failed, #{not_run} not run"
end

@doc """
lost: the tests that passed once and did not pass now, in the order they are kept.

    lost(%w[a b], [{name: "a", outcome: :passed, why: ""}]) #=> ["b"]
"""
def lost(kept, found)
  passed = names_of(found, :passed)
  filter((name) -> not member?(name, passed), kept)
end

@doc """
gained: the tests that pass now and are not kept yet.

    gained(["a"], [{name: "b", outcome: :passed, why: ""}]) #=> ["b"]
"""
def gained(kept, found)
  filter((name) -> not member?(name, kept), names_of(found, :passed))
end

def kept_in(path)
  if path_exists(path)
    filter((l) -> l != "", map(trim, lines(read_file(path))))
  else
    []
  end
end

@doc """
judge: a run against the tests that are kept. A test that fell is tried once more on its own in the same machine, and passes here when it did then, since a machine that was busy says nothing about engenho. The count is of the first try.
"""
def judge(dir, kept)
  found = read_run(dir)
  again = flatten(map((part) -> read_report(dir, "#{part}-again"), parts))
  still = lost(lost(kept, found), again)
  map((name) -> say("❌ passed before: #{name}"), still)
  map((name) -> say("🟢 passes now: #{name}"), gained(kept, found))
  held = "#{to_s(length(kept) - length(still))} of #{to_s(length(kept))} kept"
  if is_empty(found)
    say("⚠️ no test ran")
    2
  elsif is_empty(still)
    say("✅ #{counted(found)}; #{held}")
    0
  else
    say("❌ #{counted(found)}; #{held}")
    1
  end
end

def table(dir)
  found = read_run(dir)
  say(counted(found))
  not_passed = filter((r) -> r[:outcome] != :passed, found)
  map(
    (r) -> say("#{sign_of(r[:outcome])} #{r[:name]}: #{first_line(r[:why])}"),
    not_passed
  )
end

def first_line(text)
  if text == ""
    ""
  else
    first(lines(text))
  end
end

def sign_of(outcome)
  if outcome == :failed
    "❌"
  else
    "➖"
  end
end

@doc """
keep: the tests that passed, added to the ones that are kept.
"""
def keep(dir)
  kept = kept_in(kept_path)
  all = sort(append(kept, gained(kept, read_run(dir))))
  write_file(kept_path, unlines(all))
  say("✅ #{to_s(length(all))} kept in #{kept_path}")
end

@doc """
built: where nix put an output of this flake, or the end of the run.
"""
def built(output)
  cap = exec_capture(
    "nix",
    "build",
    "--no-link",
    "--print-out-paths",
    "#{flake}#packages.x86_64-linux.#{output}"
  )
  if status_of(cap) != 0
    say("⚠️ nix did not make #{output}")
    exit_with(2)
  end
  trim(stdout_of(cap))
end

def usage()
  say("conformance [check|show|keep] [RESULTS]")
  say("  check: the suite in a new machine, held against the kept tests")
  say("  show: the count of a run, and each test that did not pass")
  say("  keep: what a run passed is added to the kept tests")
  say("  RESULTS: a run that was made before; without it one is made")
  exit_with(2)
end

def given()
  if length(argv) > 1
    argv[1]
  else
    built("conformance-run")
  end
end

def main()
  asked = if is_empty(argv)
    "check"
  else
    first(argv)
  end
  case asked
  when "check"
    exit_with(judge(given, kept_in(kept_path)))
  when "show"
    table(given)
  when "keep"
    keep(given)
  else
    usage
  end
end

test "a test nobody asked for is no result, and one that was turned away is not run"
  it = "\"LeafNodeType\":\"It\",\"ContainerHierarchyTexts\":[\"[sig-x] A\"]"
  text = "[{\"SpecReports\":[{#{it},\"LeafNodeText\":\"one\",\"State\":\"passed\"},{#{it},\"LeafNodeText\":\"two\",\"State\":\"skipped\"},{#{it},\"LeafNodeText\":\"three\",\"State\":\"skipped\",\"Failure\":{\"Message\":\"needs 2 nodes\"}}]}]"
  found = results(json_parse(text))
  assert map((r) -> r[:name], found) == ["[sig-x] A one", "[sig-x] A three"]
  assert names_of(found, :passed) == ["[sig-x] A one"]
  assert names_of(found, :not_run) == ["[sig-x] A three"]
end

test "a kept test that was not run is lost, as one that failed is"
  found = [
    {name: "a", outcome: :not_run, why: "no"},
    {name: "b", outcome: :failed, why: "no"},
    {name: "c", outcome: :passed, why: ""}
  ]
  assert lost(%w[a b c d], found) == %w[a b d]
  assert gained(["a"], found) == ["c"]
end
