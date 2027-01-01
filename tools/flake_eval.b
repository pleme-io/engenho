#!/usr/bin/env -S blue --allow process --allow environment
@moduledoc """
flake_eval: evaluate every derivation a flake declares for one system, in a worker that starts again when it holds too much memory. `nix flake check --no-build` holds all of them at once, which a small runner kills.
"""

use("kazu", [:max])
use("moji", [:trim])
use("retsu", %i[first slice])
use("shisutemu", %i[status_of stderr_of stdout_of])

@doc """
argv_for: the evaluator's command line for one output of one system.

    first(argv_for("checks", "x86_64-linux", "2048")) #=> "nix-eval-jobs"
"""
def argv_for(output, system, memory)
  [
    "nix-eval-jobs",
    "--force-recurse",
    "--workers",
    "1",
    "--max-memory-size",
    memory,
    "--flake",
    ".##{output}.#{system}"
  ]
end

@doc """
jobs_in: what the evaluator said, one job on each line.

    jobs_in("warning: dirty") #=> []
"""
def jobs_in(text)
  map(
    fn(l)
      said = json_parse(l)
      {attr: json_get(said, :attr), error: json_get(said, :error)}
    end,
    filter((l) -> starts_with?(trim(l), "{"), split(text, line_break))
  )
end

@doc """
broken: the jobs that did not evaluate, each with its reason.

    broken([{attr: "a"}, {attr: "b", error: "no"}]) #=> ["b: no"]
"""
def broken(jobs)
  map(
    (j) -> "#{j[:attr]}: #{j[:error]}",
    filter((j) -> not j[:error].nil?, jobs)
  )
end

@doc """
verdict: 0 when every job evaluated, 1 when one did not, 2 when the evaluator failed or named no job.

    verdict(0, []) #=> 2
"""
def verdict(status, jobs)
  if broken(jobs) != []
    1
  elsif status != 0 or jobs == []
    2
  else
    0
  end
end

@doc """
say: Prints one line.
"""
def say(text)
  write_stdout("#{text}#{line_break}")
end

@doc """
told: Evaluates one output of the flake, prints what is broken, and answers with its verdict.
"""
def told(output, system, memory)
  ran = exec_capture(*argv_for(output, system, memory))
  jobs = jobs_in(stdout_of(ran))
  v = verdict(status_of(ran), jobs)
  say(
    "#{output}.#{system}: #{length(jobs)} evaluated, #{length(broken(jobs))} broken"
  )
  if broken(jobs) != []
    say(join(broken(jobs), line_break))
  end
  if v == 2
    say(stderr_of(ran))
  end
  v
end

@doc """
main: Evaluates every output named, and exits with the worst verdict.
"""
def main()
  if length(argv) < 3
    say("flake-eval SYSTEM MEMORY_MIB OUTPUT...")
    exit_with(2)
  end
  exit_with(
    reduce(
      (worst, v) -> max(worst, v),
      0,
      map((o) -> told(o, argv[0], argv[1]), slice(argv, 2, length(argv) - 2))
    )
  )
end

test "the evaluator's own lines are read, a good job and a broken one"
  text = "{\"attr\":\"a\",\"name\":\"x\"}#{line_break}{\"attr\":\"b\",\"error\":\"no\"}#{line_break}"
  assert jobs_in(text) == [{attr: "a", error: nil}, {attr: "b", error: "no"}]
  assert broken(jobs_in(text)) == ["b: no"]
end

test "one broken job fails the run even when the evaluator says it went well"
  assert verdict(0, [{attr: "a"}, {attr: "b", error: "x"}]) == 1
end

test "an evaluator that died is blind though every job it named was good"
  assert verdict(137, [{attr: "a"}]) == 2
  assert verdict(0, [{attr: "a"}]) == 0
end
