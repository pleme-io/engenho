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
      lands: true,
      jobs: 1,
      cores: 4,
      builds: checks(
        %w[
          a-pod-has-a-network-of-its-own-beside-others
          a-plugin-of-the-machine-links-a-pod-beside-others
          what-a-network-policy-forbids-does-not-pass-beside-others
          a-second-environment-on-one-host-meets-nothing-of-the-first
        ]
      ),
      says: "whole systems on the kernel of the builder"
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

    last(names(true)) #=> "containers"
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
build_line: the command, as the builder's shell reads it, that builds a stage. It runs there from start to end, and `--builders` empty keeps it there.
"""
def build_line(stage, rev)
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
  join(
    flatten(
      [
        %w[/run/current-system/sw/bin/nix build],
        flags,
        map((r) -> "'#{r}'", refs)
      ]
    ),
    " "
  )
end

@doc """
reach_argv: a line to the builder that says within a minute that it died.

    last(reach_argv("builder", "true")) #=> "true"
"""
def reach_argv(builder, words)
  [
    "/usr/bin/ssh",
    "-n",
    "-o",
    "BatchMode=yes",
    "-o",
    "ConnectTimeout=20",
    "-o",
    "ServerAliveInterval=15",
    "-o",
    "ServerAliveCountMax=4",
    builder,
    words
  ]
end

@doc """
start_line: start the build on the builder on its own, so that it outlives the line that started it. The kernel holds the lock for as long as the build runs and lets it go however the build ends.
"""
def start_line(at, build)
  "setsid -f flock -n -o #{at}.lock sh -c \"#{build} > #{at}.log 2>&1 && echo 0 > #{at}.rc || echo 1 > #{at}.rc\" > /dev/null 2>&1 < /dev/null; sh -c \"until test -e #{at}.log; do sleep 1; done\""
end

@doc """
wait_line: wait for the lock, then say how the build ended. It can be asked again after a line that died.

    wait_line("/tmp/a") #=> "flock /tmp/a.lock cat /tmp/a.rc"
"""
def wait_line(at)
  "flock #{at}.lock cat #{at}.rc"
end

@doc """
unbroken: call until the line holds, at most `times` more, with `pause` between two tries. Every status but a dead line's is an answer.

    unbroken(() -> {status: 0}, 3, () -> nil) #=> {status: 0}
"""
def unbroken(call, times, pause)
  got = call()
  if died?(got[:status]) and times > 0
    pause()
    unbroken(call, times - 1, pause)
  else
    got
  end
end

@doc """
died?: ssh says 255 for a line that died, and a program ended by a signal has a status below zero.

    map(died?, [255, -1, 0, 1]) #=> [true, true, false, false]
"""
def died?(status)
  status == 255 or status < 0
end

def ask(builder, words, tries)
  unbroken(() -> asked_once(builder, words), tries, () -> sleep(20))
end

def asked_once(builder, words)
  cap = exec_capture(*reach_argv(builder, words))
  {status: status_of(cap), out: stdout_of(cap), err: stderr_of(cap)}
end

@doc """
line_tries: how often a line that died is taken up again before the builder counts as gone. `GATE_LINE_TRIES` says another number.
"""
def line_tries()
  json_parse(getenv("GATE_LINE_TRIES", "60"))
end

@doc """
build_on: build a stage on a builder and say how it ended and what it wrote.
"""
def build_on(stage, builder, rev)
  at = "/tmp/engenho-gate-#{substring(rev, 0, 9)}-#{stage[:name]}-#{to_s(now_ms)}"
  started = ask(builder, start_line(at, build_line(stage, rev)), 2)
  if started[:status] != 0
    {status: 255, log: started[:err]}
  else
    ended = ask(builder, wait_line(at), line_tries)
    log = ask(builder, "flock #{at}.lock cat #{at}.log", line_tries)
    ask(builder, "sh -c 'rm -f #{at}.lock #{at}.log #{at}.rc'", 2)
    {status: ended_with(ended), log: log[:out]}
  end
end

@doc """
ended_with: the status the build left behind. A build that left none was ended from outside, and that says nothing about the change.

    ended_with({status: 0, out: "1"}) #=> 1
    ended_with({status: 1, out: ""}) #=> 255
"""
def ended_with(ended)
  if ended[:status] == 0 and trim(ended[:out]) != ""
    json_parse(trim(ended[:out]))
  else
    255
  end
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

@doc """
unable?: the builder has not what the build asks for; another one may.

    unable?("Reason: required system or feature not available") #=> true
"""
def unable?(log)
  contains?(log, "required system or feature not available")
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
told: the lines of a log that say what broke: a compiler error and what stands below it, a failed test, a panic, what a test of whole machines asked for in vain. Each line is read by itself, since a log of machines has tens of thousands.
"""
def told(log)
  found = reduce(
    (acc, line) -> tell(acc, strip_ansi(line)),
    {kept: [], below: 0},
    lines(log)
  )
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
    starts_with?(text, "!!!") and contains?(text, "Failed:") or
    starts_with?(text, "test ") and contains?(text, "FAILED")
end

def say(line)
  write_stdout(unlines([line]))
end

def log_path(dir, rev, stage)
  path_join(dir, "engenho-gate-#{substring(rev, 0, 9)}-#{stage[:name]}.log")
end

@doc """
run_stage: a stage on the first of the builders that can run it.
"""
def run_stage(stage, builders, rev)
  builder = first(builders)
  say("⏳ #{stage[:name]} on #{builder}: #{stage[:says]}")
  began = now_ms
  built = build_on(stage, builder, rev)
  log = built[:log]
  kept = log_path(getenv("TMPDIR", "/tmp"), rev, stage)
  write_file(kept, log)
  verdict = verdict_of(built[:status], log)
  minutes = floor((now_ms - began) / 60000)
  say("#{sign_of(verdict)} #{stage[:name]} #{to_s(minutes)}m  #{kept}")
  if verdict == :fail
    map(say, told(log))
  end
  if goes_on?(verdict, log, builders)
    run_stage(stage, rest(builders), rev)
  else
    verdict
  end
end

@doc """
goes_on?: whether the next builder is asked: only when this one can not run the stage. What a builder did say stands.

    goes_on?(:fail, "error", %w[a b]) #=> false
"""
def goes_on?(verdict, log, builders)
  verdict == :blind and unable?(log) and length(builders) > 1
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
  say("gate STAGE [REV] [BUILDER] [CORES]    REV is HEAD, BUILDER is rio, or more than one with commas between them, the next for what one can not run; CORES what the stage takes")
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
  builders = split(given(2, "rio"), ",")
  carried = map((s) -> held_to(s, given(3, "")), wanted)
  verdict = until_one_stops((s) -> run_stage(s, builders, at[:rev]), carried)
  if verdict == :pass and command == "land"
    exit_with(land(at[:rev]))
  end
  exit_with(exit_of(verdict))
end

test "what lands is every stage but whole machines, the cheapest first"
  assert names(true) == %w[shape compile tests store containers]
  assert map((s) -> s[:name], stages_of("land")) == names(true)
  assert map((s) -> s[:name], stages_of("machines")) == ["machines"]
end

test "a stage is built where it was sent and at the revision that was named"
  line = build_line(first(stages_of("compile")), "abc")
  assert member?("plo", reach_argv("plo", line))
  assert contains?(
    line,
    "'git+ssh://git@github.com/pleme-io/engenho?rev=abc#packages.x86_64-linux.default'"
  )
end

test "a build outlives the line that started it"
  line = start_line("/tmp/a", "nix build 'x'")
  assert starts_with?(line, "setsid -f flock -n -o /tmp/a.lock ")
  assert contains?(line, "nix build 'x' > /tmp/a.log 2>&1")
end

test "a line that died is taken up again and an answer is not asked twice"
  assert unbroken(() -> {status: 255}, 2, () -> nil)[:status] == 255
  killed = exec_capture("/bin/sh", "-c", "kill -9 $$")
  assert died?(status_of(killed))
  assert unbroken(() -> {status: 1}, 2, () -> raise("asked again")) ==
    {status: 1}
end

test "a stage goes to the next builder only when one can not run it"
  lacks = "Reason: required system or feature not available"
  assert goes_on?(verdict_of(1, lacks), lacks, %w[a b])
  assert not goes_on?(verdict_of(1, lacks), lacks, ["a"])
  assert not goes_on?(verdict_of(1, "error: test failed"), "", %w[a b])
  assert not goes_on?(verdict_of(255, ""), "", %w[a b])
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

test "a test of whole machines says what it asked for in vain"
  line = "vm-test-run-x> !!! RequestedAssertionFailed: command `apply` failed (exit code 1)"
  assert first(told(unlines(["vm-test-run-x> !!! Traceback", line]))) == line
  assert told(unlines(["vm-test-run-x> ant # Failed to chase"])) == []
end

test "a long log is told in seconds"
  text = "engenho[1116]: 2026-12-31T13:09:37.689958Z WARN engenho_controllers::watch_driver: reconcile failed (transient, a targeted retry is scheduled) controller=node-lease"
  log = unlines(
    map(
      (n) -> "\u{1b}[32mant\u{1b}[0m # \u{1b}[2m#{to_s(n)}\u{1b}[0m #{text}",
      range(1, 12000)
    )
  )
  began = now_ms
  assert told(log) == []
  assert now_ms - began < 30000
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
