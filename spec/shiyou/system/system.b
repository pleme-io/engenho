@moduledoc """
shiyou/system: the autonomous system: what one is, what lives in it, how an engenho joins and leaves, how its edge is changed, and how two systems speak.

An engenho is one machine that runs the software. A system is one or more of
them with one history. Nothing here is built; the debts are in `shiyou/scale`,
and every change and message below names the debt that will hold it. `spec/model.b`
tries every order of events for the parts that could lose something.

    map((c) -> c[:name], take(3, changes)) #=> [:found, :admit, :release]
"""

@doc """
systems: how machines are grouped. An autonomous system is one or more engenhos with one history, and every machine in it is an equal member. Where it ends is declared, never assumed: a site, a region, a tenant, a rack or anything else. A system may have any number of neighbours, of any kind; they meet at a border and gossip there.

    systems[:inside][:is] #=> "the machines that share one history, wherever its owner draws the edge"
"""
def systems()
  {
    inside: {
      is: "the machines that share one history, wherever its owner draws the edge",
      members: "equal: each holds the history, serves the API and may be elected to anything",
      decides: "a majority of the voters its members elect",
      never: "a machine that is less than the others because of where it was bought, or an edge engenho guessed"
    },
    border: {
      is: "where two systems that agreed to be neighbours meet",
      members: "speakers, elected on each side, so any member can be one",
      decides: "nothing; each side tells, and the other chooses what to believe",
      never: "a vote, a private key or a secret, or a limit on how many neighbours there are"
    }
  }
end

@doc """
identity: how one system is told from every other. A system says these of itself, signed by its own key, to each neighbour.

    identity[:name][:is] #=> "what people call it"
"""
def identity()
  {
    id: {
      is: "a number made from the system's own public key, so nobody hands numbers out and two never meet",
      changes: "never; a system with another key is another system"
    },
    type: {
      is: "a declared word for what kind of system it is, such as site, region, tenant, edge or lab; the list is open",
      changes: "by a commit; a policy may match on it, and a type a neighbour does not know gets that neighbour's default"
    },
    name: {
      is: "what people call it",
      changes: "freely; nothing is decided by it"
    }
  }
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
        "another system takes the same steps alone, and each names the other",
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
        "members, voters, claims, leases",
        :system,
        "how much room there is",
        "never; made again"
      ],
      [
        "nodes, pod and service addresses",
        :system,
        "the gate",
        "never; made again"
      ],
      [
        "a namespace and all in it",
        :system,
        "its name and home",
        "handed over whole"
      ],
      [
        "secrets",
        :system,
        "nothing, not even a name",
        "with their namespace, by the sealed road"
      ],
      [
        "volumes",
        :system,
        "nothing",
        "with their namespace, or they stop the move"
      ],
      [
        "custom kinds, classes, cluster roles, webhooks",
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
      [
        "offers, health, room",
        :system,
        "what policy lets out",
        "never; told again"
      ],
      [
        "events, logs, numbers",
        :engenho,
        "what policy lets out",
        "never; they leave by the outer carrier"
      ],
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
edge: what a system declares about where it ends. The edge is this and nothing else; an engenho outside it is not a member, however near it is.

    map((e) -> e[:name], take(2, edge)) #=> [:id, :admits]
"""
def edge()
  map(
    (e) -> {name: e[0], says: e[1], starts_as: e[2], when_changed: e[3]},
    [
      [:id, "which system", "made from the founding key", "never"],
      [
        :admits,
        "which engenhos may ask to join, by claim and by what they prove",
        "none but the first",
        "those now outside are listed, then released one by one"
      ],
      [
        :most,
        "how many engenhos it may hold",
        "none: measured first",
        "no more are let in; none is put out"
      ],
      [
        :full,
        "how much store and how many writes it may reach before it says so",
        "none: measured first",
        "it says it is full, and new namespaces go elsewhere"
      ],
      [
        :homes,
        "which namespaces may be made here",
        "all",
        "those now outside are listed, and handed over when a person says"
      ]
    ]
  )
end

@doc """
member: the life of an engenho towards systems. It is in one or in none. `within` is the longest it may stay, `late` where it goes then; the ends are none and full.

    member[0][:name] #=> :none
"""
def member()
  map(
    (s) -> {name: s[0], says: s[1], within: s[2], next: s[3], late: s[4]},
    [
      [:none, "in no system, with an empty store", nil, [:asking], nil],
      [
        :asking,
        "it showed its own key and one claim",
        "2m",
        %i[admitted none],
        :none
      ],
      [
        :admitted,
        "it has a certificate of this system and nothing else yet",
        "2m",
        %i[learning leaving],
        :leaving
      ],
      [
        :learning,
        "it takes the history; it answers nothing and votes on nothing",
        "30m",
        %i[full leaving],
        :leaving
      ],
      [
        :full,
        "an equal member: it serves, runs pods and may be elected",
        nil,
        %i[silent leaving],
        nil
      ],
      [
        :silent,
        "not heard; its votes are moved, then its pods are placed again",
        "5m",
        %i[full leaving],
        :leaving
      ],
      [
        :leaving,
        "votes first, then leases, then pods, then its place in the list",
        "15m",
        [:barred],
        :barred
      ],
      [
        :barred,
        "its certificate is refused by all; it empties its store",
        "1m",
        [:none],
        :none
      ]
    ]
  )
end

@doc """
member_ends: where an engenho may rest.

    member_ends #=> [:none, :full]
"""
def member_ends()
  %i[none full]
end

@doc """
meeting: the life of one neighbour as this side sees it. Each side runs its own, so neither waits for the other to agree about what is true.

    meeting[0][:name] #=> :named
"""
def meeting()
  map(
    (s) -> {name: s[0], says: s[1], within: s[2], next: s[3], late: s[4]},
    [
      [
        :named,
        "we named it, and wait for its hello",
        nil,
        %i[greeting ended],
        nil
      ],
      [
        :greeting,
        "ids, keys, shapes and policy are compared",
        "30s",
        %i[open refused],
        :named
      ],
      [
        :refused,
        "they do not fit; the reason is shown on both sides",
        "10m",
        %i[greeting ended],
        :named
      ],
      [
        :open,
        "each tells what its policy lets out",
        nil,
        %i[quiet refused ended],
        nil
      ],
      [
        :quiet,
        "nothing heard for three beats; its offers stay, marked old",
        "2m",
        %i[open withdrawn],
        :withdrawn
      ],
      [
        :withdrawn,
        "its offers are taken away; its hello is still listened for",
        nil,
        %i[greeting ended],
        nil
      ],
      [
        :ended,
        "a person took the name away, or the system ended; its id is remembered",
        nil,
        [],
        nil
      ]
    ]
  )
end

@doc """
meeting_ends: where a neighbour may rest.

    length(meeting_ends) #=> 4
"""
def meeting_ends()
  %i[named open withdrawn ended]
end

@doc """
envelope: what every message carries, whatever road it takes.

    envelope[:path] #=> "the systems it has passed; one that finds itself there drops it"
"""
def envelope()
  {
    from: "the id of the system that made it",
    term: "how often that system has started its count again; an older one is dropped",
    count: "one more than the last in this stream, so a hole is seen",
    path: "the systems it has passed; one that finds itself there drops it",
    shape: "which form it has; an unknown part is passed over and said",
    class: "what kind of state it is; a road refuses a class it may not carry",
    sign: "the maker's signature over all of the above and the body"
  }
end

@doc """
speech: what two systems may say. `road` is `:news` for the bus or the mesh, and `:sealed` for a line between the two that nothing in between can read. `lost` is what happens when it never comes. `held` names the debt that will test it.

    map((m) -> m[:name], take(2, speech)) #=> [:hello, :beat]
"""
def speech()
  map(
    (m) -> {name: m[0], says: m[1], road: m[2], lost: m[3], held: [m[4]]},
    [
      [
        :hello,
        "who I am, which shapes I read, what I ask for",
        :news,
        "said again until it is answered",
        "a hello that does not fit is refused with its reason"
      ],
      [
        :beat,
        "I am here, and my last count in each stream",
        :news,
        "after three the neighbour is quiet",
        "a silent neighbour is withdrawn and nothing inside stops"
      ],
      [
        :offer,
        "a service, a home, room or health, as it is now",
        :news,
        "the count shows a hole, and all is asked for",
        "news that was missed is noticed and asked for"
      ],
      [
        :withdraw,
        "an offer is no more",
        :news,
        "as for an offer; and it falls away when the maker goes quiet",
        "a silent neighbour is withdrawn and nothing inside stops"
      ],
      [
        :ask,
        "tell me all of this stream from the start",
        :news,
        "asked again",
        "news that was missed is noticed and asked for"
      ],
      [
        :whole,
        "all of a stream, with the count it stands at",
        :news,
        "asked again",
        "the bus can be emptied and engenho says it all again"
      ],
      [
        :farewell,
        "this system has ended; signed for good",
        :news,
        "it is only silent, until its founding key says so",
        "a system that ended is never believed again"
      ],
      [
        :request,
        "a call on something whose home is there, with who is asking",
        :sealed,
        "the caller is told that nobody answered",
        "a request is answered by the home of what it asks for"
      ],
      [
        :copy,
        "a namespace as it stands at one number",
        :sealed,
        "sent again",
        "a namespace moves home and loses no change"
      ],
      [
        :held,
        "I have the copy at that number",
        :sealed,
        "said again",
        "a namespace moves home and loses no change"
      ],
      [
        :release,
        "it is yours from that number on; said to one system, once, for good",
        :sealed,
        "said again; nobody serves it until it comes",
        "a handover cut at any point leaves one home"
      ]
    ]
  )
end

@doc """
changes: everything that may be done to systems. `made_of` names the smaller changes it is built from, so a split needs no rule of its own. `half` is what is true if it stops in the middle, and `held` the debts that will test it.

    map((c) -> c[:name], filter((c) -> c[:made_of] == [], changes)) #=> [:found, :admit, :release, :hand_over, :meet, :part, :rekey, :end]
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
        "an engenho in no system makes one, of which it is all",
        [],
        "it is in a system already",
        "there is a system with no name yet",
        ["a system is known by an id made from its key and a type it declares"]
      ],
      [
        :admit,
        "an engenho becomes a member",
        [],
        "the edge does not admit it, or its store is not empty",
        "it is in none, and asks again",
        [
          "an engenho belongs to one system or to none",
          "an engenho with an old history is emptied before it is let in"
        ]
      ],
      [
        :release,
        "a member becomes an engenho in no system",
        [],
        "it is the last voter, or the last copy of a volume",
        "it is still a member, and takes no new pods",
        ["a machine that leaves is drained first and forgotten after"]
      ],
      [
        :hand_over,
        "a namespace gets another home",
        [],
        "the other side lacks a kind it rests on, holds the name, or a volume cannot go",
        "one home or, for a moment, none; never two",
        [
          "a namespace moves home and loses no change",
          "a handover cut at any point leaves one home"
        ]
      ],
      [
        :meet,
        "two systems become neighbours",
        [],
        "only one of them says so",
        "each waits, and says for whom",
        ["two systems are neighbours only when both say so"]
      ],
      [
        :part,
        "two systems stop being neighbours",
        [],
        "a handover between them is under way",
        "one side has withdrawn; the other finds it quiet",
        ["a system taken out leaves nothing behind in the others"]
      ],
      [
        :rekey,
        "a system signs with another key",
        [],
        "the founding key did not sign it",
        "both keys are believed for a declared time",
        ["a system changes its signing key and keeps its id"]
      ],
      [
        :end,
        "a system stops for good",
        [],
        "it is home to a namespace, or has more than one member",
        "it is silent, and its id is not free",
        ["a system that ended is never believed again"]
      ],
      [
        :move,
        "an engenho goes to another system",
        %i[release admit],
        "either part is refused",
        "it is in none, and holds nothing",
        ["an engenho moves to another system and brings no history"]
      ],
      [
        :redraw,
        "the edge is declared anew",
        %i[move hand_over],
        "what would move was not seen by a person",
        "the new edge holds for all who ask; the old members leave one by one",
        ["an edge that is redrawn says what will move before it moves"]
      ],
      [
        :split,
        "one system becomes two",
        %i[found meet hand_over move],
        "either side would be left with no voter",
        "two neighbours, and each namespace has one home",
        ["a system is split by handing over and its quorum is never cut"]
      ],
      [
        :merge,
        "two systems become one",
        %i[hand_over move end],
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

test "a change is made of changes that are declared before it"
  names = map((c) -> c[:name], changes)
  parts = reduce((acc, c) -> append(acc, c[:made_of]), [], changes)
  assert filter((p) -> not member?(p, names), parts) == []
end

test "no secret and nothing sealed is news"
  sealed = map((m) -> m[:name], filter((m) -> m[:road] == :sealed, speech))
  assert sealed == %i[request copy held release]
end
