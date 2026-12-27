@moduledoc """
shiyou/system: the autonomous system, in as few words as it takes. Three things make all of it: an object is what is true, a hold is who may change it, and a stream is how others learn of it. A tie is the life of any two that know each other. Everything else here is one of these, used.

Nothing here is built; the debts are in `shiyou/scale`, and every row that acts
names the debt that will hold it. `spec/model.b` runs the rules in every order.

    map((w) -> w[:word], take(3, glossary)) #=> ["engenho", "system", "object"]
"""

@doc """
glossary: every word this design needs, each with one meaning. `kubernetes` is what the world already calls it, `instead_of` the words that are retired for it; a debt that uses a retired word is told by the check.

    length(glossary) #=> 10
"""
def glossary()
  map(
    (w) -> {word: w[0], is: w[1], kubernetes: w[2], instead_of: w[3]},
    [
      ["engenho", "one machine that runs the software", "Node", ["peer"]],
      ["system", "engenhos that share one history", "a cluster", ["cluster"]],
      [
        "object",
        "one named thing: what is asked of it, and what is seen of it",
        "an object, its spec and status",
        []
      ],
      [
        "class",
        "how much would be lost with a part of an object, which decides how it travels",
        "none",
        []
      ],
      [
        "hold",
        "one thing, its one holder, and a number that rises each time it is given",
        "a Lease, and leaseTransitions",
        %w[epoch fence speaker leadership]
      ],
      [
        "stream",
        "all of something once, then each change, then a mark now and then",
        "list, watch and bookmark",
        %w[gossip dispatch]
      ],
      [
        "tie",
        "the life of two that know each other: an engenho and its system, or two systems",
        "none",
        %w[border peering session]
      ],
      [
        "name",
        "what one system calls another; it means nothing anywhere else",
        "none",
        []
      ],
      [
        "edge",
        "what a system declares about who and what may be in it",
        "none",
        ["boundary"]
      ],
      [
        "duty",
        "work that is held, so it is done by as many as it needs and no more",
        "leader election",
        ["role"]
      ]
    ]
  )
end

@doc """
identity: how one system is told from every other. It says these of itself, signed, at the start of every stream.

    identity[:name][:is] #=> "what a neighbour calls it, chosen by that neighbour"
"""
def identity()
  {
    id: {
      is: "a number made from the system's founding key, so nobody hands numbers out and two never meet",
      changes: "never; a system with another founding key is another system"
    },
    key: {
      is: "what it signs with; a hold, given by the founding key",
      changes: "when it is given anew; the older number is then refused"
    },
    type: {
      is: "a declared word for what kind of system it is, such as site, region, tenant, edge or lab; the list is open",
      changes: "by a commit; a policy may match on it, and a type a neighbour does not know gets that neighbour's default"
    },
    name: {
      is: "what a neighbour calls it, chosen by that neighbour",
      changes: "whenever that neighbour likes; nobody else notices"
    }
  }
end

@doc """
holds: everything in the design that has one holder at a time. They are one kind of thing with one rule: whoever is asked to act looks at the number and refuses one lower than it has seen. `until` is when it ends by itself, `silent` what happens when the holder is not heard.

    map((h) -> h[:what], take(2, holds)) #=> ["a seat, which is one vote", "the order of all writes"]
"""
def holds()
  map(
    fn(h)
      {
        what: h[0],
        holder: h[1],
        given_by: h[2],
        until: h[3],
        silent: h[4],
        held: [h[5]]
      }
    end,
    [
      [
        "a seat, which is one vote",
        :engenho,
        "the voters",
        "given back",
        "another engenho gets a seat",
        "three voters outlive any one of them"
      ],
      [
        "the order of all writes",
        :engenho,
        "the voters",
        "a majority stops hearing it",
        "the voters choose another",
        "what is held is changed only under its newest number"
      ],
      [
        "a duty",
        :engenho,
        "the system",
        "15s",
        "any other engenho takes it",
        "every duty is taken up by any engenho and none is given by name"
      ],
      [
        "a place in the system",
        :engenho,
        "the system",
        "its certificate runs out",
        "its tie goes quiet, then closes",
        "an engenho belongs to one system or to none"
      ],
      [
        "a pod",
        :engenho,
        "the duty that places",
        "the pod ends",
        "a new pod is placed, and the old one may not come back",
        "a machine that vanishes gives its pods back"
      ],
      [
        "a volume",
        :engenho,
        "the duty that attaches",
        "its pod ends",
        "taken from it, then given to another",
        "a volume follows its pod to another machine"
      ],
      [
        "an address",
        :object,
        "the system",
        "the object ends",
        "it is kept",
        "an address is given once whichever member is asked"
      ],
      [
        "a machine that was asked for",
        :claim,
        "the system",
        "the claim ends",
        "the cloud is asked what is true",
        "a second try at one claim buys one machine"
      ],
      [
        "a namespace, which is its home",
        :system,
        "the system that holds it",
        "it is handed over",
        "a person gives it to another, from the copy",
        "a handover cut at any point leaves one home"
      ],
      [
        "the use of an offer",
        :neighbour,
        "the system that offers it",
        "its notice has passed",
        "the use ends when its tie closes",
        "an offer that is used is not ended before its notice"
      ],
      [
        "the signing key",
        :system,
        "the founding key",
        "given anew",
        "a person gives a new one",
        "a system changes its signing key and keeps its id"
      ]
    ]
  )
end

@doc """
seats: how many engenhos vote in a system of so many. Always odd, never more than five: a sixth vote makes every write wait and saves nothing. Two engenhos have one seat, since two votes would stop when either is lost.

    map(seats, [1, 2, 3, 4, 5, 500]) #=> [1, 1, 3, 3, 5, 5]
"""
def seats(engenhos)
  if engenhos >= 5
    5
  elsif engenhos >= 3
    3
  else
    1
  end
end

@doc """
duties: the whole inside of a system. Every engenho carries the same parts, and a duty says how many do it at once. `by` is `:every` when nothing is held, else what the hold is counted by. `layer` is where its code lives.

    map((d) -> d[:name], filter((d) -> d[:by] == :every, duties)) #=> [:follow, :serve, :run, :tell]
"""
def duties()
  map(
    (d) -> {name: d[0], does: d[1], by: d[2], layer: d[3]},
    [
      [
        :follow,
        "keeps the whole history, taken from any member that has it",
        :every,
        :truth
      ],
      [:serve, "answers the API", :every, :faces],
      [:run, "runs the pods it holds, and says what it sees", :every, :hands],
      [:tell, "passes on what is seen, which no vote keeps", :every, :truth],
      [:vote, "agrees to a write before it counts", :seats, :truth],
      [:order, "puts writes in their order", :one, :truth],
      [:place, "gives each pod to an engenho", :one, :judgement],
      [
        :reconcile,
        "makes what is seen like what is asked; one hold for each kind",
        :kind,
        :judgement
      ],
      [:size, "claims engenhos and lets them go", :one, :judgement],
      [:meet, "keeps the tie to one neighbour and its gate", :neighbour, :truth]
    ]
  )
end

@doc """
tie: the one life of any two that know each other. An engenho and its system have one, and so do two systems; `ties` says what each state is for them. Each side keeps its own view, so neither waits for the other to agree.

    map((s) -> s[:name], tie) #=> [:apart, :proving, :open, :quiet, :closing]
"""
def tie()
  map(
    (s) -> {name: s[0], says: s[1], within: s[2], next: s[3], late: s[4]},
    [
      [
        :apart,
        "nothing is shared; why is told, and an old number is refused",
        nil,
        [:proving],
        nil
      ],
      [
        :proving,
        "each shows its key, and what it can read",
        "30m",
        %i[open apart],
        :apart
      ],
      [:open, "each gives what it promised", nil, %i[quiet closing], nil],
      [
        :quiet,
        "nothing heard; what was given stays, marked old",
        "5m",
        %i[open closing],
        :closing
      ],
      [
        :closing,
        "what was given is taken back in order",
        "15m",
        [:apart],
        :apart
      ]
    ]
  )
end

@doc """
tie_ends: where a tie may rest.

    tie_ends #=> [:apart, :open]
"""
def tie_ends()
  %i[apart open]
end

@doc """
ties: the two uses of a tie, state by state.

    ties[:engenho][:apart] #=> "in no system, with an empty store"
"""
def ties()
  {
    engenho: {
      apart: "in no system, with an empty store",
      proving: "it shows its key and one claim, is given a certificate, and takes the history; it answers nothing",
      open: "a member, equal to every other",
      quiet: "its seat and duties go to others; then its pods are placed again",
      closing: "its seat, then its duties, then its pods, then its place"
    },
    neighbour: {
      apart: "we may have named it, but it has not named us, or its shapes or policy do not fit",
      proving: "its id, key and shapes are compared with what we declared",
      open: "a neighbour: each tells its offers, and uses what it was given",
      quiet: "its offers stay, marked old",
      closing: "uses run out their notice, handovers finish, and its offers go"
    }
  }
end

@doc """
stream: the three things ever told, inside a system and between two. They are what Kubernetes already says to anyone who watches, so change capture and NATS need no words of their own. A call is the only other way to reach something.

    map((t) -> t[:name], stream) #=> [:all, :change, :mark, :call]
"""
def stream()
  map(
    (t) -> {name: t[0], says: t[1], kubernetes: t[2], lost: t[3], held: [t[4]]},
    [
      [
        :all,
        "everything there is, at one number; the system itself comes first",
        "list",
        "asked for again",
        "the bus can be emptied and engenho says it all again"
      ],
      [
        :change,
        "one object as it is now, or that it is no more",
        "watch event",
        "the next number shows a hole, and all is asked for",
        "news that was missed is noticed and asked for"
      ],
      [
        :mark,
        "nothing newer than this number; I am here",
        "bookmark",
        "after a while the tie is quiet",
        "a silent neighbour is withdrawn and nothing inside stops"
      ],
      [
        :call,
        "do this, or show me that, with who is asking",
        "a request",
        "the caller is told that nobody answered",
        "a request is answered by the home of what it asks for"
      ]
    ]
  )
end

@doc """
roads: what a stream may travel on. A road refuses a class it may not carry, so a secret cannot be sent by mistake. The packaged bus is the first road between systems.

    map((r) -> r[:name], roads) #=> [:bus, :mesh, :line]
"""
def roads()
  [
    {
      name: :bus,
      is: "packaged change capture, NATS and Vector",
      between: "systems, and out of them",
      carries: %i[Observed Derived]
    },
    {
      name: :mesh,
      is: "QUIC, in the binary",
      between: "the engenhos of one system; two systems where a setting says so",
      carries: %i[Observed Derived Ephemeral]
    },
    {
      name: :line,
      is: "a sealed line from one engenho to another, opened by both and read by nobody between",
      between: "two systems, for a call or a handover",
      carries: %i[Observed Derived Declared IdentityAndSecrets]
    }
  ]
end

@doc """
envelope: what each thing told carries, whatever road it takes. News is told by its maker alone and never passed on, so there is no path to carry and nothing can go round.

    envelope[:from] #=> "the id of the system that made it"
"""
def envelope()
  {
    from: "the id of the system that made it",
    number: "which count this is, and one more than the last in it; so a hole is seen, and an older count is refused",
    shape: "which form it has; an unknown part is passed over and said",
    class: "how much would be lost with it; the road looks at this",
    sign: "the maker's signature over the rest"
  }
end

@doc """
walk: how anything is found among any number of systems with nobody knowing them all. A long name is a list of names, and each is read by the system the one before it led to.

    walk[0][:rule] #=> "a name is given by the one who uses it"
"""
def walk()
  map(
    (w) -> {rule: w[0], so: w[1], held: [w[2]]},
    [
      [
        "a name is given by the one who uses it",
        "no two systems ever have to agree on one, and there is no list of all",
        "a short name is the one here and a long name says which system"
      ],
      [
        "a long name is read one name at a time, by whoever holds the next one",
        "it always ends, and each system knows only its neighbours",
        "a far system is found by a walk of names each hop gives its own"
      ],
      [
        "what is written down is the walk and the id it must end at",
        "a name that now leads elsewhere is refused, never followed",
        "what a walk finds is believed only if it is the id that was asked for"
      ],
      [
        "more than one walk may be written down for one id",
        "no system on the way is needed by everyone",
        "a walk that breaks is tried another way"
      ],
      [
        "a call goes straight to what was found, as a stranger",
        "it gets what the edge there gives a stranger, until the two name each other",
        "a far system is called as a stranger and gets only what strangers get"
      ]
    ]
  )
end

@doc """
edge: what a system declares about who and what may be in it. It is this and nothing else; an engenho outside it is no member, however near it is.

    map((e) -> e[:name], edge) #=> [:admits, :most, :homes, :neighbours, :strangers]
"""
def edge()
  map(
    (e) -> {name: e[0], says: e[1], starts_as: e[2], when_changed: e[3]},
    [
      [
        :admits,
        "which engenhos may open a tie, by claim and by what they prove",
        "none but the first",
        "those now outside are listed, then their ties close one by one"
      ],
      [
        :most,
        "how many engenhos, how much store, how many writes",
        "none: measured first",
        "at the band it says it is full, and new namespaces go elsewhere; none is put out"
      ],
      [
        :homes,
        "which namespaces may have their home here",
        "all made here",
        "those now outside are listed, and handed over when a person says"
      ],
      [
        :neighbours,
        "which systems, by id, under which name; what each is told and what is believed of it",
        "none",
        "a tie opens or closes; what is told changes from the next number on"
      ],
      [
        :strangers,
        "what a system we have not named may call",
        "nothing",
        "from the next call on"
      ]
    ]
  )
end

@doc """
lives: what lives where. `in` is the one place that may change it, `told` what a neighbour may learn of it, `moves` how it gets to another system.

    map((l) -> l[:in], take(2, lives)) #=> [:engenho, :engenho]
"""
def lives()
  map(
    (l) -> {what: l[0], in: l[1], told: l[2], moves: l[3]},
    [
      ["running pods, caches", :engenho, "nothing", "never; made again"],
      ["an engenho's own key", :engenho, "nothing", "never"],
      [
        "events, logs, numbers",
        :engenho,
        "what policy lets out",
        "never; they leave by the bus"
      ],
      [
        "every hold but a home, and the engenhos and addresses they are about",
        :system,
        "how much room there is",
        "never; made again"
      ],
      [
        "a namespace and all in it",
        :system,
        "that its home is here",
        "its home is handed over, whole"
      ],
      [
        "secrets",
        :system,
        "nothing, not even a name",
        "with their namespace, by the sealed line"
      ],
      [
        "volumes",
        :system,
        "nothing",
        "with their namespace, or they stop the move"
      ],
      [
        "custom kinds, classes, roles for the whole system, webhooks",
        :system,
        "which version it has",
        "never; each system takes its own copy from git"
      ],
      [
        "who may do what",
        :system,
        "nothing",
        "never; a person's name comes from outside, rights are given here"
      ],
      ["offers", :system, "what policy lets out", "never; told again"],
      [
        "what is declared for all",
        :git,
        "everything",
        "each system takes it when it can, and says so"
      ]
    ]
  )
end

@doc """
changes: everything that may be done to systems. Five are real; each of the rest is made of them, so it has no rule of its own to get wrong. `refused` is when it does not start, `half` what is true if it stops in the middle, `held` the debts that will test it.

    map((c) -> c[:name], filter((c) -> c[:made_of] == [], changes)) #=> [:found, :open, :close, :give, :end]
"""
def changes()
  map(
    fn(c)
      {
        name: c[0],
        does: c[1],
        made_of: c[2],
        refused: c[3],
        half: c[4],
        held: c[5]
      }
    end,
    [
      [
        :found,
        "an engenho that is apart makes a system, of which it is all",
        [],
        "it has a tie already",
        "a system that nobody has named",
        ["a system is known by an id made from its key and a type it declares"]
      ],
      [
        :open,
        "a tie opens",
        [],
        "one side does not name the other, or what they prove does not fit",
        "apart, and it says why",
        ["one life of a tie is tried for engenhos and for systems"]
      ],
      [
        :close,
        "a tie closes",
        [],
        "it is the last seat, or a handover is under way",
        "closing, until its time is up",
        ["one life of a tie is tried for engenhos and for systems"]
      ],
      [
        :give,
        "a hold gets another holder, and its number rises",
        [],
        "the giver does not hold it, or the taker is not ready",
        "one holder or, for a moment, none; never two",
        ["what is held is changed only under its newest number"]
      ],
      [
        :end,
        "a system stops for good, and says so signed",
        [],
        "it is still a home, or has more than one engenho",
        "silent, and its id is not free",
        ["a system that ended is never believed again"]
      ],
      [
        :join,
        "an engenho becomes a member",
        [:open],
        "the edge does not admit it, or its store is not empty",
        "apart, and it may ask again",
        [
          "an engenho belongs to one system or to none",
          "an engenho with an old history is emptied before it is let in"
        ]
      ],
      [
        :leave,
        "a member goes",
        %i[give close],
        "it has the last copy of a volume",
        "still a member, and takes no new pods",
        ["a machine that leaves is drained first and forgotten after"]
      ],
      [
        :meet,
        "two systems become neighbours",
        [:open],
        "only one names the other",
        "each waits, and says for whom",
        ["two systems are neighbours only when both say so"]
      ],
      [
        :part,
        "two systems stop being neighbours",
        [:close],
        "a handover between them is under way",
        "one has closed; the other finds it quiet, then closes",
        ["a system taken out leaves nothing behind in the others"]
      ],
      [
        :rekey,
        "a system signs with another key",
        [:give],
        "the founding key did not sign it",
        "the older key is good until the new one is seen",
        ["a system changes its signing key and keeps its id"]
      ],
      [
        :hand_over,
        "a namespace gets another home",
        [:give],
        "the taker lacks a kind it rests on, has the name already, or a volume cannot go",
        "one home or, for a moment, none; never two",
        [
          "a namespace moves home and loses no change",
          "a handover cut at any point leaves one home"
        ]
      ],
      [
        :move,
        "an engenho goes to another system",
        %i[leave join],
        "either part is refused",
        "apart, and it holds nothing",
        ["an engenho moves to another system and brings no history"]
      ],
      [
        :redraw,
        "the edge is declared anew",
        %i[move hand_over],
        "a person has not seen what would move",
        "the new edge holds for all who ask; those outside go one by one",
        ["an edge that is redrawn says what will move before it moves"]
      ],
      [
        :split,
        "one system becomes two",
        %i[found meet hand_over move],
        "either would have no seat",
        "two neighbours, and each namespace has one home",
        ["a system is split by handing over and its quorum is never cut"]
      ],
      [
        :merge,
        "two systems become one",
        %i[hand_over move part end],
        "a name is held on both sides",
        "two neighbours, one of them smaller",
        [
          "a name held on both sides stops a merge before it starts",
          "two systems become one by handing over and the emptied one is ended"
        ]
      ]
    ]
  )
end

@doc """
costs: what each thing costs, and what makes that grow. Nothing grows with how many systems there are; that is all that "infinitely many" means here, and the check refuses a row that says otherwise.

    filter((c) -> c[:grows_with] == :systems, costs) #=> []
"""
def costs()
  map(
    (c) -> {what: c[0], grows_with: c[1], bound: c[2]},
    [
      ["what one engenho stores", :objects, "the edge, most"],
      ["what one write waits for", :seats, "five seats"],
      [
        "what the orderer sends for one write",
        :seats,
        "the rest take it from each other"
      ],
      [
        "how fast one system writes",
        :disk,
        "its orderer's disk; then a new system"
      ],
      ["what a system holds of others", :neighbours, "the edge, neighbours"],
      [
        "what one change tells between systems",
        :neighbours,
        "only those whose policy lets it out"
      ],
      [
        "how long it takes to find a far system",
        :walk,
        "the names in the walk, then none: what was found is kept"
      ],
      ["how many must agree on a name", :nothing, "one: whoever uses it"]
    ]
  )
end

@doc """
inception: how the first systems start from nothing, in order. `needs` is all a step may lean on, so no step waits for something a later one brings. `proof` is what is seen before the next step is taken.

    inception[0][:name] #=> :seal
"""
def inception()
  map(
    (i) -> {name: i[0], does: i[1], needs: i[2], proof: i[3]},
    [
      [
        :seal,
        "a founding key is made and kept away from every machine",
        "a person",
        "it signs a working key, and is put away"
      ],
      [
        :first,
        "one engenho starts on an empty disk, makes a system of one and serves",
        "the binary and its working key",
        "it answers, and says it has no bus and no neighbour"
      ],
      [
        :carried,
        "it applies what it carries and runs its first pod",
        "its own store of closures; no network",
        "a pod is ready with the network off"
      ],
      [
        :declared,
        "it takes the rest from git",
        "git, and the key that opens secrets",
        "what git says and what is here are the same"
      ],
      [
        :copied,
        "its store is copied outside and the copy is opened once",
        "a place outside it",
        "another engenho started from the copy, shut off from the rest, says the same, then is thrown away"
      ],
      [
        :bus,
        "NATS, Vector and change capture come up on it as pods",
        "what it carries",
        "a change made here is read from the bus, then the bus is emptied and it is read again"
      ],
      [
        :second,
        "another system takes the same steps alone, and each names the other by its id",
        "one commit on each side",
        "each sees the other's offer, and neither holds the other's key"
      ],
      [
        :lost,
        "the bus is ended, then one system, then all of them at once",
        "nothing new",
        "nothing inside the others stops, and all come back in any order"
      ]
    ]
  )
end

test "a change is made of changes that are declared"
  names = map((c) -> c[:name], changes)
  parts = reduce((acc, c) -> append(acc, c[:made_of]), [], changes)
  assert filter((p) -> not member?(p, names), parts) == []
end

test "nothing costs more because there are more systems"
  assert filter((c) -> c[:grows_with] == :systems, costs) == []
end

test "both kinds of tie say what every state is"
  untold = filter(
    fn(s)
      get(ties[:engenho], s[:name]).nil? or get(ties[:neighbour], s[:name]).nil?
    end,
    tie
  )
  assert untold == []
end

test "only the sealed line may carry a secret between systems"
  open = filter((r) -> member?(:IdentityAndSecrets, r[:carries]), roads)
  assert map((r) -> r[:name], open) == [:line]
end

test "losing one engenho never takes the majority once there are three"
  assert filter((n) -> seats(n) - 1 <= seats(n) / 2, range(3, 40)) == []
end
