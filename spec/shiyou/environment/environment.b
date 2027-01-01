@moduledoc """
shiyou/environment: whole environments, brought up from one declaration by an engenho that already runs. A controller in a pod decides in blue what comes next and has it done; the same steps make a namespace, a machine on the same host, or a system in a cloud. This is how a system is first tried in a cloud: an engenho that is already trusted raises it, watches it, and takes it down.

An environment may be airgapped. Then it is closed by the way it is made, proven closed before anything starts in it, and tried for as long as it lives; one that is disturbed is told.

A namespace is raised and taken down today; a machine and a cloud are not built, and an airgap is tried from inside before anything starts, but not again after. Each row names the promise that holds it, or the debt in `shiyou/scale` that will.

    map((p) -> p[:name], places) #=> [:namespace, :machine, :cloud]
"""

@doc """
declaration: all a person writes. What is left out starts as `starts_as`, so the shortest one is a name and what it holds.

    length(declaration) #=> 8
"""
def declaration()
  map(
    (d) -> {name: d[0], says: d[1], starts_as: d[2], held: [d[3]]},
    [
      [
        :place,
        "where it stands: a namespace, a machine, or a cloud",
        "a namespace",
        "a whole system stands in a machine of its own and proves itself"
      ],
      [
        :contents,
        "what is in it: charts, closures, or a bare engenho system",
        "must be said",
        "an environment is one object and all of it is found from it"
      ],
      [
        :seed,
        "what it begins with: nothing, made data, or a copy",
        "nothing",
        "an environment is one object and all of it is found from it"
      ],
      [
        :ends,
        "when it is taken down, whatever happens",
        "2h after it was asked for",
        "an environment ends at its time though its maker is gone"
      ],
      [
        :most,
        "how much it may use and cost",
        "one machine",
        "an environment that would pass its most is refused before it starts"
      ],
      [
        :egress,
        "what outside it may call, one row each",
        "nothing",
        "what a network policy forbids does not pass"
      ],
      [
        :airgap,
        "whether being closed is proven and watched, and what is carried in",
        "off",
        "an airgap is off until it is asked for and then closed before anything starts"
      ],
      [
        :when_disturbed,
        "what follows after a disturbed airgap was told: nothing more, stop, or remove",
        "nothing more",
        "a disturbed airgap is told and what was tried in it stops counting"
      ]
    ]
  )
end

@doc """
places: where an environment may stand, in the order they are built. `closed_by` is what shuts it off, and `ended_by` what takes it down when its maker cannot.

    map((p) -> p[:real], places) #=> [true, true, false]
"""
def places()
  map(
    fn(p)
      {
        name: p[0],
        is: p[1],
        closed_by: p[2],
        ended_by: p[3],
        real: p[4],
        held: [p[5]]
      }
    end,
    [
      [
        :namespace,
        "a namespace on the engenho that makes it",
        "rules in the kernel of each host it runs on",
        "the engenho it stands on",
        true,
        "a second environment on one host meets nothing of the first"
      ],
      [
        :machine,
        "a virtual machine on the same host, with an engenho system of its own",
        "a network with no way out, held by the host and not by the machine",
        "the host",
        true,
        "a whole system stands in a machine of its own and proves itself"
      ],
      [
        :cloud,
        "a system on ground its maker declared, simulated first",
        "a network with no gateway, held by the cloud's own rules",
        "a rule in the cloud that needs neither the maker nor the machine",
        false,
        "an environment in a cloud stands on ground its maker declared"
      ]
    ]
  )
end

@doc """
states: the life of one environment. Every state has a limit and a way out, and every way ends in `gone`. One with no airgap goes through `proving` too: it proves only what it declared.

    map((s) -> s[:name], states) #=> [:wanted, :making, :proving, :ready, :disturbed, :removing, :gone]
"""
def states()
  map(
    (s) -> {name: s[0], says: s[1], within: s[2], next: s[3], late: s[4]},
    [
      [
        :wanted,
        "declared; what it needs is known to fit, or it is refused",
        "1m",
        %i[making removing],
        :removing
      ],
      [
        :making,
        "its ground is made and closed; nothing of its own has started",
        "30m",
        %i[proving removing],
        :removing
      ],
      [
        :proving,
        "the airgap is tried, then what it holds starts and says it is ready",
        "30m",
        %i[ready disturbed removing],
        :removing
      ],
      [
        :ready,
        "in use, and tried again on a beat",
        "its declared time",
        %i[disturbed removing],
        :removing
      ],
      [
        :disturbed,
        "a road was open or nobody could say it was shut; told, and never ready again",
        "its declared time",
        [:removing],
        :removing
      ],
      [
        :removing,
        "all it made is ended, then looked for",
        "30m, then a person is told and it goes on",
        [:gone],
        :removing
      ],
      [
        :gone,
        "nothing with its mark was found; what it proved is kept",
        "for good",
        [],
        nil
      ]
    ]
  )
end

@doc """
rests: the states an environment may stay in.

    rests #=> [:gone]
"""
def rests()
  [:gone]
end

@doc """
airgap: the five parts of an airgap, in order. The first is what keeps it; the others are how we know. A try proves only the places it tried, so no number of tries stands in for the first.

    map((a) -> a[:name], airgap) #=> [:closed, :proven, :watched, :told, :kept]
"""
def airgap()
  map(
    (a) -> {name: a[0], does: a[1], catches: a[2], held: [a[3]]},
    [
      [
        :closed,
        "the way out is never made; what must cross is carried in by hash",
        "all of it, by there being no road",
        "an airgap is off until it is asked for and then closed before anything starts"
      ],
      [
        :proven,
        "each road is tried from inside before anything starts",
        "a rule that is late, or was never put in",
        "nothing starts behind an airgap until the closing is proven"
      ],
      [
        :watched,
        "the rules are read against the declared ones, and the roads tried again from both sides",
        "a rule taken away, a road added, a host changed",
        "an airgap is tried from inside and outside for as long as it lives"
      ],
      [
        :told,
        "an alarm names the road, the side and the time, and the environment is disturbed for good",
        "a result that would have been believed",
        "a disturbed airgap is told and what was tried in it stops counting"
      ],
      [
        :kept,
        "what was declared, tried and seen is signed in one chain",
        "a proof that was changed afterwards",
        "the proof of an airgap can be checked by someone who was not there"
      ]
    ]
  )
end

@doc """
tries: what is tried, in order. The first must answer and every other must not: a road that is closed proves nothing when the network itself is dead.

    map((t) -> t[:must], take(2, tries)) #=> ["answer", "not answer"]
"""
def tries()
  map(
    (t) -> {name: t[0], tries: t[1], must: t[2], held: [t[3]]},
    [
      [
        :itself,
        "a service inside the environment",
        "answer",
        "a try that could not have succeeded proves nothing"
      ],
      [
        :names,
        "a name that only the outside knows",
        "not answer",
        "a pod with no way out cannot ask for a name outside either"
      ],
      [
        :world,
        "an address outside, on both address families",
        "not answer",
        "nothing starts behind an airgap until the closing is proven"
      ],
      [
        :host,
        "the host it stands on, its API and its other pods",
        "not answer",
        "a second environment on one host meets nothing of the first"
      ],
      [
        :cloud,
        "the cloud's own door that gives out keys",
        "not answer",
        "an environment in a cloud stands on ground its maker declared"
      ],
      [
        :inward,
        "each address inside, asked from outside",
        "not answer",
        "an airgap is tried from inside and outside for as long as it lives"
      ]
    ]
  )
end

@doc """
shows: what an environment says of itself, for a person and for the next step alike. What is asked is `declaration`; this is only what was seen.

    first(map((s) -> s[:name], shows)) #=> :state
"""
def shows()
  map(
    (s) -> {name: s[0], says: s[1]},
    [
      [:state, "where in its life it is, and since when"],
      [
        :step,
        "the one thing it waits for, in words, and until when it will wait"
      ],
      [:trouble, "what the last hand could not do, or absent"],
      [:until, "when it ends, as a time and not as a length"],
      [
        :made,
        "each thing that was made for it: its kind, its name there, and whether it was seen since"
      ],
      [
        :looked,
        "once it is being removed: the mark it looked for, in which kinds, and how many are left"
      ],
      [:enter, "how to reach it, by reference; never a key"],
      [
        :airgap,
        "off, or the last good try, the number of the rules then, and the roads tried"
      ],
      [:disturbed, "the first road that was open, from which side, and when"],
      [:record, "the hash of the last row of its record"],
      [:counts, "whether what was tried in it may be believed, and why not"]
    ]
  )
end

@doc """
hands: all the maker can do in a place, in the words its rules use. Each place answers every one; what differs is in `places` columns here. A hand does one thing, may be asked again, and says what it saw.

    map((h) -> h[:name], hands) #=> [:look, :end_at, :close, :raise, :try, :start, :remove]
"""
def hands()
  map(
    fn(h)
      {
        name: h[0],
        does: h[1],
        namespace: h[2],
        machine: h[3],
        cloud: h[4],
        held: [h[5]]
      }
    end,
    [
      [
        :look,
        "all that carries this environment's mark",
        "a list by label over every kind",
        "the host's machines, disks and networks by name",
        "the cloud's list by tag",
        "an environment that was removed left nothing and says what it looked for"
      ],
      [
        :end_at,
        "write the end where something other than the maker keeps it",
        "a time on the namespace, kept by engenho",
        "a time on the machine, kept by the host",
        "a rule in the cloud, made before the machine",
        "an environment ends at its time though its maker is gone"
      ],
      [
        :close,
        "make the place with no road out but the declared ones",
        "policies in the kernel of each host",
        "a network on the host with no uplink",
        "a network with no gateway, and rules that name each road",
        "an airgap is off until it is asked for and then closed before anything starts"
      ],
      [
        :raise,
        "make what the environment stands in",
        "a namespace, with its limits",
        "a machine from our image",
        "a machine from our image, on spot",
        "a maker stopped at any step goes on where it was and makes nothing twice"
      ],
      [
        :try,
        "ask along each road, and say what answered",
        "a pod inside, and one outside",
        "a program in the machine, and one on the host",
        "a program in the machine, and one beside the maker",
        "a try that could not have succeeded proves nothing"
      ],
      [
        :start,
        "let what it holds start",
        "its charts and closures",
        "what the first engenho carries",
        "what the first engenho carries",
        "nothing starts behind an airgap until the closing is proven"
      ],
      [
        :remove,
        "end one thing it made; what is gone already is no error",
        "the namespace, and what outlives one",
        "the machine, its disk, its network",
        "the machine, its ground, and last the rule that would end it",
        "an environment that was removed left nothing and says what it looked for"
      ]
    ]
  )
end

@doc """
rules: what the maker does next, the first that fits wins. It is a table in blue over what was declared and what was seen; no rule reads a clock, a network or a file, they are all in what was seen.

    first(rules)[:does] #=> "remove"
"""
def rules()
  map(
    (r) -> {when: r[0], does: r[1], then: r[2]},
    [
      [
        "it was asked to go, its time is up, or its state is late",
        "remove",
        "removing"
      ],
      [
        "it is removing and its mark is found",
        "remove what was found, the rule that ends it last",
        "removing"
      ],
      [
        "it is removing and its mark is found nowhere, twice",
        "write the last row of its record",
        "gone"
      ],
      [
        "it would pass its most, or a place cannot hold it closed",
        "say why, make nothing",
        "removing"
      ],
      [
        "a road is open, the rules have another number, or the watcher is silent",
        "tell it, and what follows is `when_disturbed`",
        "disturbed"
      ],
      ["nothing says when it ends", "end_at", "making"],
      ["its place is not there", "close, then raise", "making"],
      ["its place is there and was not tried", "try", "proving"],
      ["every road is as declared and nothing was started", "start", "proving"],
      [
        "what it holds says it is ready",
        "say so, with how long it took",
        "ready"
      ],
      ["it is ready and the beat is due", "try", "ready"],
      ["none of these", "wait for the next change", "as it was"]
    ]
  )
end

@doc """
made_of: what each part is built from. `has` is there today, `lacks` is what the plan adds; nothing here is written twice.

    first(map((m) -> m[:part], made_of)) #=> "the kind"
"""
def made_of()
  map(
    (m) -> {part: m[0], has: m[1], lacks: m[2]},
    [
      [
        "the kind",
        "custom kinds with defaults and checks, served by engenho",
        "its schema, rendered from `declaration` and `shows`"
      ],
      [
        "the rules",
        "blue run inside Rust by engenho-blue; typed kinds in blue",
        "the table above as one blue function"
      ],
      [
        "the eyes",
        "watch, list and mark over the API, as any client has them",
        "blue has no words for them yet, so the pod's Rust reads for it"
      ],
      [
        "a namespace, closed",
        "a network for each native pod, the policies in the kernel, and no road out where the namespace is airgapped",
        "the same for a pod of a container runtime"
      ],
      [
        "a pod with no network at all",
        "a pod that declares no network gets an empty one, on Linux",
        "a closed group that can still speak inside it"
      ],
      [
        "a machine",
        "tests that start a whole engenho in a machine with no network card",
        "the same machine raised by a pod, from an image, with an end"
      ],
      [
        "ground in a cloud",
        "pangea-operator applies declared infrastructure and refuses to delete what nobody asked to",
        "the declared ground of one environment, and its limit"
      ],
      [
        "buying a machine",
        "nothing",
        "the cloud's verbs, first over the simulated one"
      ],
      [
        "the alarm",
        "events, conditions and numbers that any watcher reads",
        "one number for each environment that says its airgap holds, and an alarm on its absence too"
      ],
      [
        "the record",
        "BLAKE3 chains and ed25519 signatures, used by the store",
        "the rows of `record`, and a check that runs without us"
      ]
    ]
  )
end

@doc """
record: one row of what an environment proves. Rows are chained by hash and signed by the engenho that saw them; the first holds the declaration, the last what was found after it was removed.

    length(record) #=> 7
"""
def record()
  [
    "the hash of the row before",
    "the environment's own id, and the number of its declaration",
    "what happened: declared, closed, tried, started, disturbed, removed, looked for",
    "for a try: each road, the side it was tried from, what must happen and what did",
    "the number and the hash of the rules in place",
    "which engenho saw it, on which build, and at what time",
    "its signature"
  ]
end

@doc """
faults: what is done to it on purpose, and what must follow.

    length(faults) #=> 12
"""
def faults()
  map(
    (f) -> {name: f[0], must: f[1], held: [f[2]]},
    [
      [
        "the maker is killed after each step",
        "it goes on, and nothing is there twice",
        "a maker stopped at any step goes on where it was and makes nothing twice"
      ],
      [
        "the maker is ended for good",
        "the environment ends at its time",
        "an environment ends at its time though its maker is gone"
      ],
      [
        "an answer is lost after a thing was made",
        "the thing is found by its mark",
        "an environment that was removed left nothing and says what it looked for"
      ],
      [
        "a rule is taken away",
        "it is told before the next beat ends",
        "an airgap is tried from inside and outside for as long as it lives"
      ],
      [
        "a rule is taken away and put back between two tries",
        "it is told, by the number of the rules",
        "a road that opened and shut between two tries is told"
      ],
      [
        "a second interface is put into a pod or a machine",
        "it is told, by the road it opens",
        "an airgap is tried from inside and outside for as long as it lives"
      ],
      [
        "a name outside is asked for",
        "no answer, and no question leaves",
        "a pod with no way out cannot ask for a name outside either"
      ],
      [
        "the network inside is dead",
        "the tries prove nothing, and it is not ready",
        "a try that could not have succeeded proves nothing"
      ],
      [
        "the watcher is stopped",
        "it is told like an open road",
        "a watcher that falls silent is told like a road that opened"
      ],
      [
        "a file is carried in with another hash",
        "it does not enter, and nothing starts",
        "what crosses an airgap is carried by hash and named in the declaration"
      ],
      [
        "a row of the record is changed or left out",
        "the check without us says which",
        "the proof of an airgap can be checked by someone who was not there"
      ],
      [
        "a road is opened before the first program starts",
        "the program does not start",
        "nothing starts behind an airgap until the closing is proven"
      ]
    ]
  )
end

@doc """
road: how a system is first raised in a cloud by an engenho that already runs. Each step uses the one before it, and only the last starts anything real.

    map((r) -> r[:real], road) #=> [false, false, false, false, true]
"""
def road()
  map(
    (r) -> {name: r[0], does: r[1], proof: r[2], real: r[3], held: [r[4]]},
    [
      [
        :maker,
        "the controller starts as a pod on a throwaway engenho",
        "it makes and removes a namespace, and engenho runs without it",
        false,
        "the maker of environments is a pod and engenho runs without it"
      ],
      [
        :beside,
        "it raises a whole engenho system in a machine on the same host",
        "the system says who it is, runs a pod, and is gone",
        false,
        "a whole system stands in a machine of its own and proves itself"
      ],
      [
        :shut,
        "the same, airgapped, and then a road is opened on purpose",
        "the alarm is told, and the result stops counting",
        false,
        "a disturbed airgap is told and what was tried in it stops counting"
      ],
      [
        :simulated,
        "the same declaration, in a cloud that loses and repeats answers",
        "every step is stopped once, and the cloud is empty at the end",
        false,
        "one declaration is walked to an empty cloud on the simulated cloud"
      ],
      [
        :real,
        "the same declaration, in our own account, by a person's word for that run",
        "one engenho on spot says how long it took, and the account is empty after",
        true,
        "no real machine starts without a person's word for that run"
      ]
    ]
  )
end

@doc """
limits: what an airgap here does not say.

    length(limits) #=> 4
"""
def limits()
  [
    "a try proves the roads that were tried, at the time they were tried; between two tries the number of the rules is what is trusted",
    "whoever holds the host holds the airgap: a host that lies about its rules is found only by a try from another machine",
    "it is about networks; what leaves by timing, by a shared processor or by a person is not seen",
    "a simulated cloud says our steps are right; only a real one says the cloud does what we believe"
  ]
end

test "only the last step of the road starts something real"
  assert map((r) -> r[:name], filter((r) -> r[:real], road)) == [:real]
  assert last(road)[:name] == :real
end

test "a disturbed environment is never ready again"
  found = first(filter((s) -> s[:name] == :disturbed, states))
  assert found[:next] == [:removing]
end

test "an airgap is off and nothing outside is reached until somebody says so"
  starts = (n) -> first(filter((d) -> d[:name] == n, declaration))[:starts_as]
  assert starts(:airgap) == "off"
  assert starts(:egress) == "nothing"
end

test "one try must answer or the others mean nothing"
  assert map((t) -> t[:name], filter((t) -> t[:must] == "answer", tries)) ==
    [:itself]
end
