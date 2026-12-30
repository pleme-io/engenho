#!/usr/bin/env -S blue --allow process --allow filesystem --allow environment --allow clock
@moduledoc """
The one way a change of engenho is compiled, tested and landed. A stage is a list of flake outputs built on a builder at a pushed revision, so a run is repeated by its revision, a stage that passed before answers at once, and this machine builds nothing. `land` runs every landing stage and moves main only when all of them passed.

    first(names(true)) #=> "shape"
"""

use("moji", %i[lines substring trim])
use("retsu", %i[first is_empty last rest])
use("ronri", [:any])
use("settei", [:merge])
use("shisutemu", %i[status_of stderr_of stdout_of strip_ansi])

@doc """
stages: in the order they are run, the cheapest answer first. `lands` says whether main asks for it; `jobs` and `cores` are what a builder with 16 threads carries beside its own work.
"""
def stages()
  [
    {
      name: "shape",
      lands: true,
      jobs: 4,
      cores: 2,
      builds: checks(
        %w[
          typed-config
          spec
          gen-confirm
          flake-surface
          cri-tool
          flake-eval-tool
          gate-tool
        ]
      ),
      says: "the options, the spec, the lock and the tools"
    },
    {
      name: "compile",
      lands: true,
      jobs: 6,
      cores: 8,
      builds: ["packages.x86_64-linux.default"],
      says: "the daemon, crate by crate; every error of every crate in one run"
    },
    {
      name: "tests",
      lands: true,
      jobs: 1,
      cores: 8,
      builds: checks(["tests"]),
      says: "every test of the workspace"
    },
    {
      name: "store",
      lands: true,
      jobs: 1,
      cores: 8,
      builds: checks(%w[store build store-trial store-size store-size-records]),
      says: "the store under faults, judged, and what a write costs"
    },
    {
      name: "containers",
      lands: false,
      jobs: 1,
      cores: 4,
      builds: checks(
        %w[
          a-pod-has-a-network-of-its-own-beside-others
          a-plugin-of-the-machine-links-a-pod-beside-others
          what-a-network-policy-forbids-does-not-pass-beside-others
        ]
      ),
      says: "whole systems on the kernel of the builder; run it when the network of pods changed"
    },
    {
      name: "machines",
      lands: false,
      jobs: 1,
      cores: 4,
      builds: checks(
        %w[
          native-delegation
          a-disk-the-host-unmounts-is-free
          native-cgroups-vm
          a-service-finishes-before-engenho-ends
          native-outlive-vm
          two-versions-of-engenho-share-one-system-while-it-is-upgraded
          two-versions-serve-one-system-while-links-are-cut
          a-pod-on-one-machine-reaches-a-pod-on-another
          engenhos-that-all-lost-each-other-keep-their-stores-and-their-seats
          no-client-is-refused-while-a-whole-system-is-upgraded
          the-maker-of-environments-is-a-pod-and-engenho-runs-without-it
          the-first-engenho-starts-with-nothing-else-running
          cri-vm
          cri-vm-crio
        ]
      ),
      says: "whole machines; run it when the kubelet, a runtime or what members say to each other changed"
    }
  ]
end

def checks(names)
  map((n) -> "checks.x86_64-linux.#{n}", names)
end

@doc """
names: the stages, or only the ones main asks for.

    last(names(true)) #=> "store"
"""
def names(landing)
  map((s) -> s[:name], filter((s) -> s[:lands] or not landing, stages))
end

@doc """
stages_of: what a command runs: one stage, all that land, or nothing for a word that is no stage.

    stages_of("nothing") #=> []
"""
def stages_of(command)
  if command == "land" or command == "all"
    filter((s) -> s[:lands], stages)
  else
    filter((s) -> s[:name] == command, stages)
  end
end

@doc """
build_argv: the command that builds a stage on `builder`. It runs there from start to end, and `--builders` empty keeps it there.
"""
def build_argv(stage, builder, rev)
  refs = map(
    (b) -> "git+ssh://git@github.com/pleme-io/engenho?rev=#{rev}##{b}",
    stage[:builds]
  )
  flags = [
    "--no-link",
    "-L",
    "--keep-going",
    "--max-jobs",
    to_s(stage[:jobs]),
    "--cores",
    to_s(stage[:cores]),
    "--option",
    "builders",
    "''"
  ]
  reach = ["-o", "BatchMode=yes", "-o", "ServerAliveInterval=30", builder]
  flatten(
    [
      ["/usr/bin/ssh"],
      reach,
      %w[/run/current-system/sw/bin/nix build],
      flags,
      map((r) -> "'#{r}'", refs)
    ]
  )
end

@doc """
verdict_of: what a finished build says. A builder that was not reached or can not run it, or a build that was killed, proves nothing about the change: it is blind, and never red. A builder that named its own failure was reached, whatever status came back.

    verdict_of(0, "") #=> :pass
    verdict_of(255, "") #=> :blind
    verdict_of(1, "error: test failed") #=> :fail
    verdict_of(255, "Reason: builder failed with exit code 101.") #=> :fail
"""
def verdict_of(status, log)
  if status == 0
    :pass
  elsif killed?(log)
    :blind
  elsif status == 255 and not contains?(log, "builder failed with exit code")
    :blind
  else
    :fail
  end
end

def killed?(log)
  any(
    (sign) -> contains?(log, sign),
    [
      "signal: 9",
      "signal: 15",
      "exit code 137",
      "exit code 143",
      "No space left on device",
      "required system or feature not available",
      "the machine was held up and its times say nothing"
    ]
  )
end

@doc """
told: the lines of a log that say what broke: a compiler error and what stands below it, a failed test, a panic.
"""
def told(log)
  found = reduce(tell, {kept: [], below: 0}, lines(strip_ansi(log)))
  found[:kept]
end

def tell(acc, line)
  if breaks?(line)
    {kept: append(acc[:kept], [line]), below: below(line)}
  elsif acc[:below] > 0
    {kept: append(acc[:kept], [line]), below: acc[:below] - 1}
  else
    acc
  end
end

def below(line)
  if contains?(line, "FAILED")
    0
  elsif contains?(line, "panicked at")
    4
  else
    12
  end
end

def breaks?(line)
  text = trim(last(split(line, "> ")))
  starts_with?(text, "error") or
    contains?(text, "panicked at") or
    starts_with?(text, "test ") and contains?(text, "FAILED")
end

def say(line)
  write_stdout(unlines([line]))
end

def log_path(dir, rev, stage)
  path_join(dir, "engenho-gate-#{substring(rev, 0, 9)}-#{stage[:name]}.log")
end

def run_stage(stage, builder, rev)
  say("⏳ #{stage[:name]} on #{builder}: #{stage[:says]}")
  began = now_ms
  cap = exec_capture(*build_argv(stage, builder, rev))
  log = stderr_of(cap)
  kept = log_path(getenv("TMPDIR", "/tmp"), rev, stage)
  write_file(kept, log)
  verdict = verdict_of(status_of(cap), log)
  minutes = floor((now_ms - began) / 60000)
  say("#{sign_of(verdict)} #{stage[:name]} #{to_s(minutes)}m  #{kept}")
  if verdict == :fail
    map(say, told(log))
  end
  verdict
end

@doc """
sign_of: a verdict as a reader sees it.

    map(sign_of, %i[pass fail blind]) #=> ["✅", "❌", "⚠️"]
"""
def sign_of(verdict)
  case verdict
  when :pass
    "✅"
  when :fail
    "❌"
  else
    "⚠️"
  end
end

@doc """
until_one_stops: each stage in turn, and nothing after the first that did not pass, since what a later one says would be about the same fault.

    until_one_stops((s) -> s, %i[pass fail pass]) #=> :fail
    until_one_stops((s) -> s, []) #=> :blind
"""
def until_one_stops(judge, list)
  if is_empty(list)
    :blind
  else
    reduce((so_far, s) -> next_verdict(so_far, judge, s), :pass, list)
  end
end

def next_verdict(so_far, judge, stage)
  if so_far == :pass
    judge(stage)
  else
    so_far
  end
end

@doc """
git_call: the words git is started with. A line to the remote that died is given up after a minute; without this git waits on it for ever.

    last(git_call(["fetch"])) #=> "fetch"
"""
def git_call(args)
  flatten(
    [
      "-c",
      "core.sshCommand=ssh -o BatchMode=yes -o ConnectTimeout=20 -o ServerAliveInterval=15 -o ServerAliveCountMax=4",
      args
    ]
  )
end

def git(*args)
  exec_capture("git", *git_call(args))
end

@doc """
revision: the commit to gate, or why it cannot be. A builder reads what was pushed, so a commit the remote does not have is refused here.
"""
def revision(named)
  found = trim(
    stdout_of(git("rev-parse", "--verify", "--quiet", "#{named}^{commit}"))
  )
  if found == ""
    {why: "#{named} is no commit here"}
  elsif pushed?(found)
    {rev: found}
  else
    {why: "#{named} is not pushed; push its branch first"}
  end
end

@doc """
pushed?: the remote is asked first, since this clone may not have heard of a branch yet; an older commit of a branch is found among the branches it knows.
"""
def pushed?(rev)
  contains?(stdout_of(git("ls-remote", "--heads", "origin")), rev) or
    trim(stdout_of(git("branch", "-r", "--contains", rev))) != ""
end

@doc """
land: main moves to `rev` when it only goes forward.
"""
def land(rev)
  git("fetch", "--quiet", "origin", "main")
  if status_of(git("merge-base", "--is-ancestor", "origin/main", rev)) != 0
    say("❌ main moved: rebase on origin/main, push, and gate the new commit")
    1
  else
    pushed = git("push", "origin", "#{rev}:refs/heads/main")
    say(trim(stderr_of(pushed)))
    if status_of(pushed) == 0
      say("✅ main is #{rev}")
      0
    else
      1
    end
  end
end

def exit_of(verdict)
  case verdict
  when :pass
    0
  when :fail
    1
  else
    2
  end
end

@doc """
spec_programs: what the spec answers, and the program that answers it.
"""
def spec_programs()
  [
    [
      "next",
      ["next.b"],
      "what can be built now, the debt that opens the most first"
    ],
    ["lacks", %w[next.b lacks], "the promises commit REV does not keep"],
    ["check", ["check.b"], "where the spec and the code part"],
    ["render", ["render.b"], "write spec/MAP.md from the spec"]
  ]
end

@doc """
spec_argv: the program and arguments for a word the spec answers, or nil when it answers no such word.

    spec_argv("lacks", ["abc"]) #=> ["spec/next.b", "lacks", "abc"]
    spec_argv("compile", []) #=> nil
"""
def spec_argv(command, more)
  found = filter((p) -> first(p) == command, spec_programs)
  if is_empty(found)
    nil
  else
    program = first(found)[1]
    flatten([["spec/#{first(program)}"], rest(program), more])
  end
end

@doc """
words_ref: the shared spec words at the commit the lock names.
"""
def words_ref(lock)
  node = json_get(
    json_get(json_get(json_get(lock, :nodes), :root), :inputs),
    "bidama-tsukiawase"
  )
  at = json_get(json_get(json_get(lock, :nodes), node), :locked)
  "github:#{json_get(at, "owner")}/#{json_get(at, "repo")}/#{json_get(at, "rev")}"
end

@doc """
ask_the_spec: run one of the spec's programs with the blue this node has and the words the lock names; nothing is built.
"""
def ask_the_spec(program)
  ref = words_ref(json_parse(read_file("flake.lock")))
  got = exec_capture("nix", "flake", "prefetch", "--json", ref)
  if status_of(got) == 0
    words = json_get(json_parse(stdout_of(got)), :storePath)
    exec_into(
      [["BLUE_PATH", "#{words}/bidamas:spec"]],
      "blue",
      "run",
      "--quiet",
      *program
    )
  else
    say(trim(stderr_of(got)))
    exit_with(2)
  end
end

def usage()
  say("gate STAGE [REV] [BUILDER] [CORES]    REV is HEAD, BUILDER is rio, CORES what the stage takes")
  map((s) -> say("  #{s[:name]}: #{s[:says]}"), stages)
  say("  all: every stage main asks for")
  say("  land: all, then main moves to REV")
  map((p) -> say("  #{first(p)}: #{p[2]}"), spec_programs)
  exit_with(2)
end

@doc """
held_to: a stage on a builder that has less to give: `cores` for each build and one build at a time. With no number it takes what it says.

    held_to({jobs: 6, cores: 8}, "4") #=> {jobs: 1, cores: "4"}
    held_to({jobs: 6, cores: 8}, "") #=> {jobs: 6, cores: 8}
"""
def held_to(stage, cores)
  if cores == ""
    stage
  else
    merge(stage, {jobs: 1, cores:})
  end
end

def given(at, otherwise)
  if length(argv) > at
    argv[at]
  else
    otherwise
  end
end

def main()
  command = given(0, "")
  asked = spec_argv(command, rest(argv))
  if not asked.nil?
    ask_the_spec(asked)
  end
  wanted = stages_of(command)
  if is_empty(wanted)
    usage
  end
  at = revision(given(1, "HEAD"))
  if not at[:why].nil?
    say("❌ #{at[:why]}")
    exit_with(2)
  end
  builder = given(2, "rio")
  carried = map((s) -> held_to(s, given(3, "")), wanted)
  verdict = until_one_stops((s) -> run_stage(s, builder, at[:rev]), carried)
  if verdict == :pass and command == "land"
    exit_with(land(at[:rev]))
  end
  exit_with(exit_of(verdict))
end

test "what lands is every stage but whole systems, the cheapest first"
  assert names(true) == %w[shape compile tests store]
  assert map((s) -> s[:name], stages_of("land")) == names(true)
  assert map((s) -> s[:name], stages_of("machines")) == ["machines"]
end

test "a stage is built where it was sent and at the revision that was named"
  cmd = build_argv(first(stages_of("compile")), "plo", "abc")
  assert member?("plo", cmd)
  assert last(cmd) ==
    "'git+ssh://git@github.com/pleme-io/engenho?rev=abc#packages.x86_64-linux.default'"
end

test "a build that was killed is blind and a build that failed is red"
  assert verdict_of(
    1,
    "process didn't exit successfully (signal: 9, SIGKILL)"
  ) == :blind
  assert verdict_of(1, "error[E0063]: missing field") == :fail
end

test "a builder that has not what a build asks for says nothing about the change"
  assert verdict_of(1, "Reason: required system or feature not available") ==
    :blind
end

test "a time taken on a machine that was held up is blind and a slow store is red"
  assert verdict_of(
    1,
    "1000 objects, 4 times: the machine was held up and its times say nothing: [write_p99_ms 82 is over 30]"
  ) == :blind
  assert verdict_of(
    1,
    join_lines(
      [
        "1000 objects: measured again, the machine was late too",
        "1000 objects: [write_p99_ms 82 is over 30]"
      ]
    )
  ) == :fail
end

test "git does not wait for ever on a line that died"
  call = git_call(%w[fetch origin])
  assert first(call) == "-c"
  assert contains?(join(call, " "), "ServerAliveCountMax=")
  assert last(call) == "origin"
end

test "a builder that named its failure is red though the line to it broke"
  assert verdict_of(255, "Reason: builder failed with exit code 101.") == :fail
  assert verdict_of(255, "Connection closed by remote host") == :blind
  assert verdict_of(255, "builder failed with exit code 137.") == :blind
end

test "a log is told by its errors and what stands below them"
  log = unlines(
    ["a> Compiling x", "a> error[E0063]: missing field", "a>   --> src/a.rs:3"]
  )
  assert told(log) == ["a> error[E0063]: missing field", "a>   --> src/a.rs:3"]
  assert told(unlines(["a> test one ... ok"])) == []
  assert length(told(unlines(["a> test one ... FAILED"]))) == 1
end

test "nothing runs after a stage that did not pass"
  assert until_one_stops((s) -> s, %i[blind pass]) == :blind
  assert until_one_stops((s) -> s, %i[pass pass]) == :pass
end

test "a log is kept under its commit and its stage"
  assert log_path("/t", "0123456789abcdef", {name: "shape"}) ==
    "/t/engenho-gate-012345678-shape.log"
end

test "the shared words are read at the commit the lock names"
  node = "{\"locked\":{\"owner\":\"o\",\"repo\":\"r\",\"rev\":\"v\"}}"
  root = "{\"inputs\":{\"bidama-tsukiawase\":\"t\"}}"
  assert words_ref(
    json_parse("{\"nodes\":{\"root\":#{root},\"t\":#{node}}}")
  ) == "github:o/r/v"
end
