@moduledoc """
shiyou/plan: the order everything owed is built in, as waves. A wave ends with something a person can see. A debt belongs to the wave that names it in `first`, else to the wave that has its rung, so each belongs to one. `spec/check.b` says when a debt has no wave, or waits for one that comes later.

What makes it grow without a limit comes first: systems that hear each other, then one that writes faster than one log, then many that answer as one. No wave but the last needs a person, so the work goes on while none is there. `left_to_a_person` lists all that a person is needed for, and what holds until they answer.

A real cloud is the last wave: nothing waits for it, and it has no debt, only questions that nothing else can answer.

    retsu::first(map((w) -> w[:name], waves)) #=> :raise
"""

use("retsu", %i[find_first flat_map index_of])

@doc """
waves: in the order they are built. `on` is what it needs to be tried, `seen` what a person is shown at the end.

    length(waves) #=> 12
"""
def waves()
  map(
    fn(w)
      {name: w[0], gives: w[1], on: w[2], seen: w[3], rungs: w[4], first: w[5]}
    end,
    [
      [
        :raise,
        "one declaration raises a namespace and takes it down",
        "one engenho",
        "the maker is killed at every step, and at the end nothing is left",
        [],
        []
      ],
      [
        :close,
        "a pod reaches what it declared and nothing else",
        "two engenhos in virtual machines",
        "a packet that is not allowed does not arrive, on one machine and between two",
        [:close],
        []
      ],
      [
        :bus,
        "systems hear each other",
        "several systems in virtual machines",
        "every road between them is cut in turn, and all of them agree again",
        [:bind],
        ["a whole system runs again from one seed"]
      ],
      [
        :split,
        "one system writes faster than one log allows",
        "engenhos in virtual machines",
        "writes rise with the voters, and a control plane we did not write runs on it",
        %i[split etcd_face],
        []
      ],
      [
        :span,
        "many systems answer as one, and change shape while they serve",
        "many systems in virtual machines",
        "a namespace moves, a system splits and two become one, and no change is lost",
        %i[span reshape],
        []
      ],
      [
        :airgap,
        "an environment is closed, proven closed, and told when it is not",
        "the same builder",
        "a road is opened on purpose in every way we know, and each one is told",
        [:environment],
        []
      ],
      [
        :beside,
        "a whole engenho system is raised in a machine of its own",
        "a builder that runs a machine inside a machine",
        "it says who it is, how long it took to its first pod, and is gone",
        [:boot],
        ["a whole system stands in a machine of its own and proves itself"]
      ],
      [
        :rehearse,
        "the whole way to a cloud and back, on the simulated one",
        "the simulated cloud",
        "every step is cut once, and the cloud is empty after each",
        [:abroad],
        [
          "each proof of birth stops what it says it stops",
          "both clouds answer the same tests",
          "a second try at one claim buys one machine",
          "a machine no claim explains is ended",
          "a ceiling stops buying and tells a person"
        ]
      ],
      [
        :grow,
        "a system buys, warms and renews its own machines",
        "the simulated cloud",
        "a day of load is played, and no pod waits longer than its pool allows",
        %i[breathe warm renew],
        []
      ],
      [
        :store,
        "a store that is judged by others, holds more than memory, and comes back",
        "engenhos in virtual machines",
        "a judge we did not write finds nothing lost, and a system is made again from git and one key",
        %i[trial keep inception],
        []
      ],
      [
        :together,
        "machines join by any member, and a Mac holds its pods",
        "engenhos in virtual machines, and a Mac",
        "a large system costs its leader no more than a small one",
        %i[face join reach leave],
        []
      ],
      [
        :real,
        "one engenho starts in our own account, and is gone at its time",
        "a real cloud, by a person's word for that run",
        "the answers to what only a real cloud knows",
        [],
        []
      ]
    ]
  )
end

@doc """
only_real: what nothing but a real cloud can answer. Everything else is proven before.

    length(only_real) #=> 5
"""
def only_real()
  [
    "how long it takes from launch to the first pod",
    "whether the cloud answers as the simulated one does, in its refusals too",
    "whether its rules close the network as we read them",
    "whether a machine ends at its time with its maker gone",
    "whether the proof a machine gives of its birth is what we expect"
  ]
end

@doc """
before_real: what must be so before a person is asked for the first real run.

    retsu::first(before_real) #=> "every wave before it is done, and main says so"
"""
def before_real()
  [
    "every wave before it is done, and main says so",
    "the run is written down: its place, its most, its end, and what it will answer",
    "the rule that ends it was tried on the simulated cloud with everything else gone",
    "the account is our own, and is looked at before and after",
    "a person says yes to that run; a yes is used up by it"
  ]
end

@doc """
left_to_a_person: all that only a person decides. `until` is what holds while nobody has answered, so no wave waits for it but the last.

    retsu::first(map((a) -> a[:wave], left_to_a_person)) #=> :real
"""
def left_to_a_person()
  map(
    (a) -> {about: a[0], when: a[1], until: a[2], wave: a[3]},
    [
      [
        "the first machine in a real cloud, and each run after it",
        "every wave before it is done",
        "the simulated cloud answers",
        :real
      ],
      [
        "who holds the key that opens the sealed copies of a system",
        "a person wants their own system sealed",
        "the setting is off, and the tests make keys of their own",
        nil
      ],
      [
        "a switch that takes a system away from the people who use it",
        "told before it, and not waited for",
        "it runs first where nobody notices, and several changes share one switch",
        nil
      ]
    ]
  )
end

@doc """
wave_of: the wave a debt is built in, nil when it has none.

    wave_of({rung: :bind, name: "x"}) #=> :bus
"""
def wave_of(debt)
  named = find_first((w) -> member?(debt[:name], w[:first]), waves)
  held = named or find_first((w) -> member?(debt[:rung], w[:rungs]), waves)
  if held.nil?
    nil
  else
    held[:name]
  end
end

@doc """
of_wave: the debts one wave pays.

    of_wave(:bus, [{rung: :bind, name: "x"}, {rung: :keep, name: "y"}]) #=> [{rung: :bind, name: "x"}]
"""
def of_wave(name, debts)
  filter((d) -> wave_of(d) == name, debts)
end

@doc """
unplanned: where the plan does not hold together, as sentences.

    unplanned([{rung: :nowhere, name: "a", after: []}]) #=> ["a is owed and no wave pays it"]
"""
def unplanned(debts)
  order = map((w) -> w[:name], waves)
  at = (n) -> index_of(order, wave_of(n))
  names = map((d) -> d[:name], debts)
  lost = filter((d) -> wave_of(d).nil?, debts)
  placed = filter((d) -> not wave_of(d).nil?, debts)
  append(
    map((d) -> "#{d[:name]} is owed and no wave pays it", lost),
    flat_map(
      placed,
      fn(d)
        map(
          fn(o)
            "#{d[:name]} is built in #{to_s(wave_of(d))} and waits for #{o[:name]}, which comes later in #{to_s(wave_of(o))}"
          end,
          filter((o) -> member?(o[:name], d[:after]) and at(o) > at(d), placed)
        )
      end
    ),
    if debts == [] or lost != []
      []
    else
      flat_map(
        waves,
        fn(w)
          map(
            (n) -> "wave #{to_s(w[:name])} names #{n}, which is owed no longer",
            filter((n) -> not member?(n, names), w[:first])
          )
        end
      )
    end
  )
end

test "a real cloud is the last wave and nothing is owed in it"
  found = retsu::last(waves)
  assert found[:name] == :real
  assert found[:rungs] == [] and found[:first] == []
end

test "only the last wave waits for a person"
  waits = filter((a) -> not a[:wave].nil?, left_to_a_person)
  assert map((a) -> a[:wave], waits) == [retsu::last(waves)[:name]]
end

test "a rung belongs to one wave"
  all = flat_map(waves, (w) -> w[:rungs])
  assert distinct(all) == all
end
