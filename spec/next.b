@moduledoc """
What to build next, and what a machine still lacks. `blue run spec/next.b` names the debts that wait for nothing, the one that opens the most first; `blue run spec/next.b keep` those of one rung. `blue run spec/next.b lacks REV` names the promises kept here that commit REV does not keep, so a machine that runs REV does not either.

    head_of([]) #=> "0 can be built now"
"""

use("moji", [:lines])
use("retsu", %i[first is_empty size])
use("shisutemu", %i[status_of stdout_of])
use("shiyou", [:promises])
use("shiyou/scale", [:owed])
use("tsukiawase", [:ready])

def say(line)
  write_stdout(unlines([line]))
end

@doc """
head_of: the line above the list.

    head_of([{name: "a"}]) #=> "1 can be built now"
"""
def head_of(debts)
  "#{to_s(size(debts))} can be built now"
end

@doc """
line_of: one debt as it is shown: how many wait behind it, its rung, its name and what it asks.

    first(lines(line_of({rung: :keep, name: "a", says: "b", opens: 3}))) #=> "🟢 opens 3 · keep · a"
"""
def line_of(debt)
  join_lines(
    [
      "🟢 opens #{to_s(debt[:opens])} · #{to_s(debt[:rung])} · #{debt[:name]}",
      "     #{debt[:says]}"
    ]
  )
end

@doc """
of_rung: the debts of one rung, or all of them when none is named.

    of_rung([{rung: :keep}, {rung: :join}], "keep") #=> [{rung: :keep}]
"""
def of_rung(debts, rung)
  filter((d) -> rung == "" or to_s(d[:rung]) == rung, debts)
end

@doc """
lacking: the promises whose name is not in the spec another commit had.

    lacking([{name: "a"}], "") #=> [{name: "a"}]
"""
def lacking(kept, text)
  filter((p) -> not contains?(text, "\"#{p[:name]}\""), kept)
end

def next_of(rung)
  found = of_rung(ready(owed), rung)
  say(head_of(found))
  map((d) -> say(line_of(d)), found)
  0
end

def lacks(rev)
  there = exec_capture("git", "show", "#{rev}:spec/shiyou/shiyou.b")
  if status_of(there) == 0
    found = lacking(promises, stdout_of(there))
    say(
      "#{to_s(size(found))} of #{to_s(size(promises))} promises are not in #{rev}"
    )
    map((p) -> say("⚪ #{p[:name]}"), found)
    if is_empty(found)
      0
    else
      1
    end
  else
    say("⚠️ #{rev} has no spec here: fetch it, or it is older than the spec")
    2
  end
end

def main()
  if size(argv) == 2 and argv[0] == "lacks"
    exit_with(lacks(argv[1]))
  elsif size(argv) == 1
    exit_with(next_of(argv[0]))
  else
    exit_with(next_of(""))
  end
end

test "what is built next waits for nothing that is owed"
  names = map((o) -> o[:name], owed)
  waits = filter(
    (d) -> size(filter((n) -> member?(n, names), d[:after])) > 0,
    ready(owed)
  )
  assert waits == []
end

test "a promise the other commit wrote down is not lacking there"
  kept = [{name: "a b"}, {name: "c d"}]
  assert lacking(kept, "[:truth, \"a b\", \"x\"]") == [{name: "c d"}]
end
