#!/usr/bin/env -S blue --allow process --allow filesystem --allow environment --allow clock
@moduledoc """
The one way a change of engenho is compiled, tested and landed. A stage is a list of flake outputs built on a builder at a pushed revision, so a run is repeated by its revision, a stage that passed before answers at once, and this machine builds nothing. `land` runs every landing stage and moves main only when all of them passed.

    first(names(true)) #=> "shape"
"""

use("kazu", %i[clamp max min])
use("moji", %i[lines substring trim])
use("retsu", %i[first is_empty last rest])
use("ronri", [:any])
use("settei", [:merge])
use("shisutemu", %i[status_of stderr_of stdout_of strip_ansi])

@doc """
stages: the cheapest answer first. `lands` says whether main asks for it, and what does not land is for the night. Stages of one `wave` run at the same time. `jobs` and `cores` are the most a stage can use and `needs` the memory it takes, in MiB: a builder is chosen by what it has free, and gives what it has.
"""
def stages()
  [
    {
      name: "shape",
      lands: true,
      wave: 1,
      needs: 4096,
      jobs: 4,
      cores: 2,
      builds: checks(
        %w[
          typed-config
          a-spec-edit-rebuilds-no-daemon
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
      wave: 2,
      needs: 12288,
      jobs: 6,
      cores: 8,
      builds: map(
        (n) -> "packages.x86_64-linux.#{n}",
        %w[
          default
          engenho-environment
          engenho-mcp
          engenho-cluster-config-render
        ]
      ),
      says: "every program that ships, crate by crate; every error of every crate in one run"
    },
    {
      name: "tests",
      lands: true,
      wave: 3,
      needs: 12288,
      jobs: 1,
      cores: 8,
      builds: checks(["tests"]),
      says: "every test of the workspace"
    },
    {
      name: "store",
      lands: true,
      wave: 3,
      needs: 8192,
      jobs: 1,
      cores: 8,
      builds: checks(%w[store build]),
      says: "the store under faults, judged"
    },
    {
      name: "containers",
      lands: true,
      wave: 3,
      needs: 6144,
      jobs: 1,
      cores: 4,
      builds: checks(
        %w[
          a-pod-has-a-network-of-its-own-beside-others
          a-pod-with-users-of-its-own-is-root-inside-and-nobody-outside
          a-plugin-of-the-machine-links-a-pod-beside-others
          what-a-network-policy-forbids-does-not-pass-beside-others
          a-second-environment-on-one-host-meets-nothing-of-the-first
          an-airgap-is-off-until-it-is-asked-for-and-then-closed-before-anything-starts
          nothing-starts-behind-an-airgap-until-the-closing-is-proven
          the-binary-we-ship-is-judged-from-outside
        ]
      ),
      says: "whole systems on the kernel of the builder"
    },
    {
      name: "cost",
      lands: true,
      wave: 4,
      needs: 4096,
      jobs: 1,
      cores: 8,
      builds: checks(%w[store-size store-size-records]),
      says: "what a write costs, measured with no other stage beside it"
    },
    {
      name: "night",
      lands: false,
      wave: 5,
      needs: 12288,
      jobs: 1,
      cores: 8,
      builds: checks(
        %w[store-trial store-size-at-length store-size-records-at-length]
      ),
      says: "the store under faults for long, judged, and with a hundred thousand objects"
    },
    {
      name: "machines",
      lands: false,
      wave: 6,
      needs: 8192,
      jobs: 1,
      cores: 4,
      builds: checks(
        %w[
          native-delegation
          a-disk-the-host-unmounts-is-free
          native-cgroups-vm
          a-pod-divides-the-resources-it-was-given
          a-machine-under-test-is-a-pod-of-engenho
          a-sub-path-stays-in-its-volume
          a-tree-of-any-depth-ends-no-engenho
          a-volume-is-given-and-not-what-a-link-names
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

@doc """
checks: The checks of the flake with these names.

    checks(["a"]) #=> ["checks.x86_64-linux.a"]
"""
def checks(names)
  map((n) -> "checks.x86_64-linux.#{n}", names)
end

@doc """
names: the stages, or only the ones main asks for.

    last(names(true)) #=> "cost"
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
  elsif command == "nightly"
    filter((s) -> not s[:lands], stages)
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
    "''",
    "--option",
    "narinfo-cache-negative-ttl",
    "0"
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
ssh_program: the one this machine came with, which reads its keychain, or the one on the path where there is none.
"""
def ssh_program()
  if path_exists("/usr/bin/ssh")
    "/usr/bin/ssh"
  else
    "ssh"
  end
end

@doc """
reach_argv: a line to the builder that says within a minute that it died.

    last(reach_argv("builder", "true")) #=> "true"
"""
def reach_argv(builder, words)
  [
    ssh_program,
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
held: a line that waits on the builder until what the stage needs is free there and promised to nobody else. A builder without that door runs it at once.

    held("nix build", {name: "store", needs: 8192}, "abc", {door: false}) #=> "nix build"
"""
def held(line, stage, rev, room)
  if room[:door]
    "sentinela --config #{door_config} hold --as 'engenho gate #{stage[:name]} #{substring(rev, 0, 9)}' --need-mib #{to_s(stage[:needs])} --wait-seconds #{to_s(room[:patience])} -- #{line}"
  else
    line
  end
end

@doc """
door_config: The settings of the door that hands out build slots.
"""
def door_config()
  getenv("GATE_DOOR_CONFIG", "/etc/pleme-gitops/config.yaml")
end

@doc """
door_line: The directory where builds wait for a slot.
"""
def door_line()
  getenv("GATE_DOOR_LINE", "/run/pleme-host-build.lock.line")
end

@doc """
start_line: start the build on the builder on its own, so that it outlives the line that started it. The kernel holds the lock for as long as the build runs and lets it go however the build ends.
"""
def start_line(at, build)
  "setsid -f flock -n -o #{at}.lock sh -c \"#{build} > #{at}.log 2>&1 && echo 0 > #{at}.rc || echo 1 > #{at}.rc\" > /dev/null 2>&1 < /dev/null; sh -c \"until test -e #{at}.log; do sleep 1; done\""
end

@doc """
wait_line: wait for the lock, then say how the build ended, when it began and when it ended. It can be asked again after a line that died.

    wait_line("/tmp/a") #=> "flock /tmp/a.lock sh -c 'cat /tmp/a.rc && stat -c %Y /tmp/a.lock /tmp/a.rc'"
"""
def wait_line(at)
  "flock #{at}.lock sh -c 'cat #{at}.rc && stat -c %Y #{at}.lock #{at}.rc'"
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

@doc """
ask: A builder's answer, asked again when the connection breaks.
"""
def ask(builder, words, tries)
  unbroken(() -> asked_once(builder, words), tries, () -> sleep(20))
end

@doc """
asked_once: A builder's answer to one call.
"""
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
started: a stage begun on the builder it was given. The line to it is free again at once, so another stage can begin.
"""
def started(place, rev)
  stage = place[:stage]
  builder = place[:room][:builder]
  say("⏳ #{stage[:name]} on #{builder}: #{stage[:says]}")
  at = "/tmp/engenho-gate-#{substring(rev, 0, 9)}-#{stage[:name]}-#{to_s(now_ms)}"
  line = held(build_line(stage, rev), stage, rev, place[:room])
  merge(place, {at:, began: ask(builder, start_line(at, line), 2)})
end

@doc """
ended: wait for a stage that was begun, and say how it ended and what it wrote.
"""
def ended(begun)
  at = begun[:at]
  builder = begun[:room][:builder]
  if begun[:began][:status] != 0
    {status: 255, log: begun[:began][:err], minutes: 0}
  else
    got = ask(builder, wait_line(at), line_tries)
    log = ask(builder, "flock #{at}.lock cat #{at}.log", line_tries)
    ask(builder, "sh -c 'rm -f #{at}.lock #{at}.log #{at}.rc'", 2)
    {status: ended_with(got), log: log[:out], minutes: minutes_of(got[:out])}
  end
end

@doc """
minutes_of: how long a build took by the clock of its builder, the time it waited there included.

    minutes_of("0\n1000\n1120\n") #=> 2
    minutes_of("") #=> 0
"""
def minutes_of(said)
  times = map(trim, lines(trim(said)))
  if length(times) < 3
    0
  else
    floor((json_parse(times[2]) - json_parse(times[1])) / 60)
  end
end

@doc """
ended_with: the status the build left behind. A build that left none was ended from outside, and that says nothing about the change.

    ended_with({status: 0, out: "1\n1000\n1120"}) #=> 1
    ended_with({status: 1, out: ""}) #=> 255
"""
def ended_with(got)
  if got[:status] == 0 and trim(got[:out]) != ""
    json_parse(trim(first(lines(trim(got[:out])))))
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
  elsif killed?(log) or turned_away?(log)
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

@doc """
turned_away?: the builder had no room for the stage for as long as it waited.

    turned_away?("ERROR sentinela: hold: not run error=...") #=> true
"""
def turned_away?(log)
  contains?(log, "hold: not run")
end

@doc """
held_up?: the builder was too busy for a time taken on it to mean anything.

    held_up?("1000 objects: the machine was held up and its times say nothing: []") #=> true
"""
def held_up?(log)
  contains?(log, held_up_words)
end

@doc """
held_up_words: What a test prints when the machine was too busy for its times to count.
"""
def held_up_words()
  "the machine was held up and its times say nothing"
end

@doc """
killed?: Whether a log shows that the run was stopped from outside, which says nothing of the code.

    killed?("signal: 9") #=> true
    killed?("assertion failed") #=> false
"""
def killed?(log)
  any(
    (sign) -> contains?(log, sign),
    [
      "Failed to fetch git repository",
      "signal: 9",
      "signal: 15",
      "exit code 137",
      "exit code 143",
      "No space left on device",
      "required system or feature not available",
      held_up_words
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

@doc """
tell: The kept lines with one more read: the ones that name a fault, and a few under each.
"""
def tell(acc, line)
  if breaks?(line)
    {kept: append(acc[:kept], [line]), below: below(line)}
  elsif acc[:below] > 0
    {kept: append(acc[:kept], [line]), below: acc[:below] - 1}
  else
    acc
  end
end

@doc """
below: How many lines are worth keeping under one that names a fault.

    below("thread panicked at a") #=> 4
"""
def below(line)
  if contains?(line, "FAILED")
    0
  elsif contains?(line, "panicked at")
    4
  else
    12
  end
end

@doc """
breaks?: Whether a line names a fault.

    breaks?("error: no") #=> true
    breaks?("ok") #=> false
"""
def breaks?(line)
  text = trim(last(split(line, "> ")))
  starts_with?(text, "error") or
    contains?(text, "panicked at") or
    starts_with?(text, "!!!") and contains?(text, "Failed:") or
    starts_with?(text, "test ") and contains?(text, "FAILED")
end

@doc """
say: Prints one line.
"""
def say(line)
  write_stdout(unlines([line]))
end

@doc """
log_path: Where a stage's log is written.

    log_path("/l", "0123456789ab", {name: "fast"}) #=> "/l/engenho-gate-012345678-fast.log"
"""
def log_path(dir, rev, stage)
  path_join(dir, "engenho-gate-#{substring(rev, 0, 9)}-#{stage[:name]}.log")
end

@doc """
room_line: what a builder is asked before it is given work: its threads, its load, its free memory, how many wait for room there, and whether it has a door where they wait.
"""
def room_line()
  "sh -c 'nproc; cut -d\" \" -f1 /proc/loadavg; grep MemAvailable /proc/meminfo; ls #{door_line} 2>/dev/null | wc -l; test -r #{door_config} && command -v sentinela; true'"
end

@doc """
room_of: what a builder has free at this moment: threads nobody uses, memory in MiB, and how many already wait for it. Nothing when it did not say.

    room_of("a", "16\n4.0\nMemAvailable: 2097152 kB\n3\n") #=> {builder: "a", idle: 12, free: 2048, line: 3, door: false}
    room_of("a", "") #=> nil
"""
def room_of(builder, said)
  told = map(trim, lines(trim(said)))
  if length(told) < 4
    nil
  else
    kib = first(split(trim(last(split(told[2], ":"))), " "))
    {
      builder:,
      idle: floor(json_parse(told[0]) - json_parse(told[1])),
      free: floor(json_parse(kib) / 1024),
      line: json_parse(told[3]),
      door: length(told) > 4
    }
  end
end

@doc """
rooms_of: What each builder has free, without the ones that do not answer.
"""
def rooms_of(builders)
  filter(
    (r) -> r != nil,
    map((b) -> room_of(b, ask(b, room_line, 2)[:out]), builders)
  )
end

@doc """
roomiest: the builder with the most idle threads among those that have the memory and nobody waiting. When there is none, the one with the shortest line, and of those the one with the most memory.

    roomiest([{builder: "a", idle: 9, free: 1, line: 0}, {builder: "b", idle: 2, free: 8, line: 0}], 4)[:builder] #=> "b"
    roomiest([{builder: "a", idle: 9, free: 8, line: 3}, {builder: "b", idle: 2, free: 2, line: 0}], 4)[:builder] #=> "b"
"""
def roomiest(rooms, needs)
  fit = filter((r) -> r[:free] >= needs and r[:line] == 0, rooms)
  if is_empty(fit)
    most((r) -> r[:free], filter((r) -> r[:line] == shortest(rooms), rooms))
  else
    most((r) -> r[:idle], fit)
  end
end

@doc """
shortest: The shortest waiting line of the rooms.

    shortest([{line: 3}, {line: 1}]) #=> 1
"""
def shortest(rooms)
  reduce((least, r) -> min(least, r[:line]), first(rooms)[:line], rooms)
end

@doc """
most: The room with the most of something free.

    most((r) -> r, [1, 3, 2]) #=> 3
"""
def most(free, rooms)
  reduce(
    fn(best, r)
      if free(r) > free(best)
        r
      else
        best
      end
    end,
    first(rooms),
    rest(rooms)
  )
end

@doc """
placed: each stage with the builder it goes to. What one stage takes is no longer free for the next, so stages of one wave spread over the builders.
"""
def placed(stages_in, rooms)
  reduce(place_next, {places: [], rooms:}, stages_in)[:places]
end

@doc """
place_next: The places so far with one more stage put where there is most room.
"""
def place_next(acc, stage)
  room = roomiest(acc[:rooms], stage[:needs])
  given = fitted(stage, room)
  left = merge(
    room,
    {
      idle: room[:idle] - given[:jobs] * given[:cores],
      free: room[:free] - stage[:needs]
    }
  )
  patience = if length(acc[:rooms]) > 1
    900
  else
    14400
  end
  {
    places: append(
      acc[:places],
      [{stage: given, room: merge(room, {patience:})}]
    ),
    rooms: map(
      fn(r)
        if r[:builder] == room[:builder]
          left
        else
          r
        end
      end,
      acc[:rooms]
    )
  }
end

@doc """
fitted: a stage takes the threads its builder has idle, never more than it can use and never fewer than two for each build.

    fitted({jobs: 1, cores: 8}, {idle: 5})[:cores] #=> 5
    fitted({jobs: 2, cores: 8}, {idle: -3})[:cores] #=> 2
"""
def fitted(stage, room)
  share = floor(room[:idle] / stage[:jobs])
  merge(stage, {cores: clamp(share, 2, max(2, stage[:cores]))})
end

@doc """
run_wave: stages that say nothing about each other, all at the same time. Every one is heard to its end, so one run names every fault.
"""
def run_wave(stages_in, builders, rev)
  rooms = rooms_of(builders)
  if is_empty(rooms)
    say("⚠️ no builder answered: #{join(builders, ", ")}")
    :blind
  else
    begun = map((p) -> started(p, rev), placed(stages_in, rooms))
    worst(map((b) -> heard(b, builders, rev), begun))
  end
end

@doc """
heard: how a stage ended, told. What its builder can not run, or has no room for, goes to the others.
"""
def heard(begun, builders, rev)
  stage = begun[:stage]
  built = ended(begun)
  log = built[:log]
  kept = log_path(getenv("TMPDIR", "/tmp"), rev, stage)
  write_file(kept, log)
  verdict = verdict_of(built[:status], log)
  say("#{sign_of(verdict)} #{stage[:name]} #{to_s(built[:minutes])}m  #{kept}")
  if verdict == :fail
    map(say, told(log))
  end
  if goes_on?(verdict, log, builders)
    others = filter((b) -> b != begun[:room][:builder], builders)
    run_wave([stage], others, rev)
  else
    verdict
  end
end

@doc """
goes_on?: whether another builder is asked: only when this one can not run the stage, has no room for it, or was too busy to measure on. What a builder did say stands.

    goes_on?(:fail, "error", %w[a b]) #=> false
"""
def goes_on?(verdict, log, builders)
  verdict == :blind and
    (unable?(log) or turned_away?(log) or held_up?(log)) and
    length(builders) > 1
end

@doc """
worst: what stages that ran together say as one. A fault is named before a builder that said nothing.

    worst(%i[pass blind fail]) #=> :fail
    worst(%i[pass blind]) #=> :blind
    worst(%i[pass pass]) #=> :pass
"""
def worst(verdicts)
  if member?(:fail, verdicts)
    :fail
  elsif member?(:blind, verdicts)
    :blind
  else
    :pass
  end
end

@doc """
waves: stages by the wave they run in, in order.

    map(length, waves(stages_of("land"))) #=> [1, 1, 3, 1]
"""
def waves(stages_in)
  if is_empty(stages_in)
    []
  else
    now = first(stages_in)[:wave]
    append(
      [filter((s) -> s[:wave] == now, stages_in)],
      waves(filter((s) -> s[:wave] != now, stages_in))
    )
  end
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
until_one_stops: each wave in turn, and nothing after the first that did not pass, since what a later one says would be about the same fault.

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

@doc """
next_verdict: A stage's verdict, or the earlier one when that was not a pass.

    next_verdict(:fail, (_s) -> :pass, 1) #=> :fail
"""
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

@doc """
git: A git command's whole result.
"""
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
forward?: whether main only goes forward to `rev`. It is asked before the first stage too, for a run that can not land is an hour lost.
"""
def forward?(rev)
  git("fetch", "--quiet", "origin", "main")
  ahead = status_of(git("merge-base", "--is-ancestor", "origin/main", rev)) == 0
  if not ahead
    say("❌ main moved: rebase on origin/main, push, and gate the new commit")
  end
  ahead
end

@doc """
land: main moves to `rev` when it only goes forward.
"""
def land(rev)
  if not forward?(rev)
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

@doc """
exit_of: The exit code of a verdict: 0 pass, 1 fail, 2 anything that says nothing of the code.

    exit_of(:blind) #=> 2
"""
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

@doc """
usage: Prints how the gate is called, and exits 2.
"""
def usage()
  say("gate STAGE [REV] [BUILDER] [CORES]    REV is HEAD, BUILDER is rio,plo or others with commas between them, chosen by what each has free; CORES the most a build takes")
  map((s) -> say("  #{s[:name]}: #{s[:says]}"), stages)
  say("  all: every stage main asks for")
  say("  nightly: every stage main does not ask for")
  say("  land: all, then main moves to REV")
  map((p) -> say("  #{first(p)}: #{p[2]}"), spec_programs)
  exit_with(2)
end

@doc """
held_to: a stage on a builder that has less to give: `cores` for each build and one build at a time. With no number it takes what it says.

    held_to({jobs: 6, cores: 8}, "4") #=> {jobs: 1, cores: 4}
    held_to({jobs: 6, cores: 8}, "") #=> {jobs: 6, cores: 8}
"""
def held_to(stage, cores)
  if cores == ""
    stage
  else
    merge(stage, {jobs: 1, cores: json_parse(cores)})
  end
end

@doc """
given: An argument by its place, or a default.
"""
def given(at, otherwise)
  if length(argv) > at
    argv[at]
  else
    otherwise
  end
end

@doc """
main: Runs the stages asked for, each where there is room. With `land`, main moves only when all of them pass.
"""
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
  builders = split(given(2, "rio,plo"), ",")
  carried = map((s) -> held_to(s, given(3, "")), wanted)
  if command == "land" and not forward?(at[:rev])
    exit_with(1)
  end
  verdict = until_one_stops(
    (wave) -> run_wave(wave, builders, at[:rev]),
    waves(carried)
  )
  if verdict == :pass and command == "land"
    exit_with(land(at[:rev]))
  end
  exit_with(exit_of(verdict))
end

test "what lands is every stage but whole machines, the cheapest first"
  assert names(true) == %w[shape compile tests store containers cost]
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

test "stages of one wave go where there is room, and the second counts what the first took"
  rooms = [
    {builder: "a", idle: 12, free: 20000, line: 0, door: true},
    {builder: "b", idle: 10, free: 20000, line: 0, door: false}
  ]
  wave = waves(stages_of("land"))[2]
  places = placed(wave, rooms)
  assert map((p) -> p[:stage][:name], places) == %w[tests store containers]
  assert map((p) -> p[:room][:builder], places) == %w[a b a]
  assert map((p) -> p[:stage][:cores], places) == [8, 8, 4]
  full = [
    {builder: "a", idle: 30, free: 100, line: 0, door: true},
    {builder: "b", idle: 1, free: 9000, line: 0, door: false}
  ]
  alone = placed([wave[1]], full)
  assert alone[0][:room][:builder] == "b"
  assert alone[0][:stage][:cores] == 2
end

test "a stage waits at the door of a builder that has one, and says what it needs"
  stage = {name: "store", needs: 8192}
  line = held("nix build", stage, "0123456789", {door: true, patience: 900})
  assert contains?(line, "hold --as 'engenho gate store 012345678'")
  assert contains?(line, "--need-mib 8192 --wait-seconds 900 -- nix build")
  assert verdict_of(1, "hold: not run error=the line") == :blind
  assert goes_on?(:blind, "hold: not run error=the line", %w[a b])
  assert not goes_on?(:blind, "hold: not run error=the line", ["a"])
end

test "a time is measured with no other stage beside it"
  timed = (s) -> any((b) -> contains?(b, "store-size"), s[:builds])
  assert every?(
    (wave) -> length(wave) == 1 or not any(timed, wave),
    waves(stages_of("land"))
  )
  assert any(timed, stages_of("land"))
end

test "what main does not ask for is the work of the night"
  night = map((s) -> s[:name], stages_of("nightly"))
  assert night == %w[night machines]
  assert not any((n) -> member?(n, names(true)), night)
  trial = "checks.x86_64-linux.store-trial"
  assert member?(trial, first(stages_of("night"))[:builds])
  assert not any((s) -> member?(trial, s[:builds]), stages_of("land"))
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

test "a builder that could not read the revision says nothing about the change"
  assert verdict_of(1, "error: Failed to fetch git repository ssh://a") ==
    :blind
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

test "a long log is told in about the time its lines take one by one"
  text = "engenho[1116]: 2026-12-31T13:09:37.689958Z WARN engenho_controllers::watch_driver: reconcile failed (transient, a targeted retry is scheduled) controller=node-lease"
  log = unlines(
    map(
      (n) -> "\u{1b}[32mant\u{1b}[0m # \u{1b}[2m#{to_s(n)}\u{1b}[0m #{text}",
      range(1, 2000)
    )
  )
  took = fn(work)
    began = now_ms
    assert work() != nil
    now_ms - began
  end
  least = (work) -> min(took(work), took(work))
  one_by_one = least(() -> map(strip_ansi, lines(log)))
  assert least(() -> told(log)) < 3 * max(one_by_one, 1)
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
