@moduledoc """
shiyou/environment: whole environments, brought up from one declaration by an engenho that already runs. A controller in a pod decides in blue what comes next and has it done; the same steps make a namespace, a machine on the same host, or a system in a cloud. This is how a system is first tried in a cloud: an engenho that is already trusted raises it, watches it, and takes it down.

An environment may be airgapped. Then it is closed by the way it is made, proven closed before anything starts in it, and tried for as long as it lives; a gap that is disturbed is told.

Nothing here is built. Each row names the debt in `shiyou/scale` that will hold it.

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
        :holds,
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
        :reaches,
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
        "what follows after a disturbed gap was told: nothing more, stop, or remove",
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
        "the gap is tried, then what it holds starts and says it is ready",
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
        "the gap opened or nobody could say it was closed; told, and never ready again",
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
airgap: the five parts of a gap, in order. The first is what keeps it; the others are how we know. A try proves only the places it tried, so no number of tries stands in for the first.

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
        "the same, airgapped, and then the gap is opened on purpose",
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
    "a try proves the roads that were tried, at the time they were tried; between two tries the rules are what is trusted",
    "whoever holds the host holds the gap: a host that lies about its rules is found only by a try from another machine",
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
  assert starts(:reaches) == "nothing"
end

test "one try must answer or the others mean nothing"
  assert map((t) -> t[:name], filter((t) -> t[:must] == "answer", tries)) ==
    [:itself]
end
