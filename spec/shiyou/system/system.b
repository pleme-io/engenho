@moduledoc """
shiyou/system: the autonomous system, in as few words as it takes. Three things make all of it: an object is what is true, a hold is who may change it, and a stream is how others learn of it. What has a version number is in the history, which one system keeps as if it were one etcd; what has none is gossip, and nobody may act on it alone. A tie is the life of any two that know each other. Everything else here is one of these, used.

What is built is a promise in `shiyou`, what is not is a debt in `shiyou/scale`,
and every row that acts names the one that holds it. `spec/model.b` runs the rules in every order.

    map((w) -> w[:word], take(3, glossary)) #=> ["engenho", "system", "object"]
"""

@doc """
glossary: every word this design needs, each with one meaning. `kubernetes` is what the world already calls it, `instead_of` the words that are retired for it; a debt that uses a retired word is told by the check.

    length(glossary) #=> 18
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
        ["dispatch"]
      ],
      [
        "history",
        "every write of one system in one line of numbers; it is what Kubernetes takes for etcd, and it ends at the edge",
        "etcd",
        ["federation"]
      ],
      [
        "gossip",
        "what engenhos of one system say of themselves and pass on; it has no number and is never an object",
        "none",
        ["fabric"]
      ],
      [
        "news",
        "a stream from one system to its neighbour, told by its maker and never passed on",
        "none",
        []
      ],
      [
        "tie",
        "the life of two that know each other: an engenho and its system, or two systems",
        "none",
        %w[border peering session association]
      ],
      [
        "proof",
        "the other's signed answer to a question we asked; it is worth less every second, and nothing after its time",
        "none",
        ["heartbeat"]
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
      ],
      [
        "environment",
        "something whole that is raised from one declaration, used, and taken down",
        "none",
        ["sandbox"]
      ],
      [
        "road",
        "a way a packet or a question for a name can take between the inside and the outside; it is open or shut",
        "what a NetworkPolicy allows",
        []
      ],
      [
        "gap",
        "a time in which a service does not answer; never an airgap",
        "downtime",
        []
      ],
      [
        "airgap",
        "no road between an environment and the outside, proven before it is used and tried for as long as it lives; its parts are roads, open or shut",
        "NetworkPolicy, with nothing that proves it",
        [
          "open gap",
          "gap opened",
          "gap that opened",
          "gap was opened",
          "disturbed gap",
          "gap is disturbed",
          "gap holds"
        ]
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
holds: everything in the design that has one holder at a time. They are one kind of thing with one rule: whoever is asked to act looks at the number, keeps the highest it has seen on its own disk, and refuses a lower one. `until` is when it ends by itself, `silent` what happens when the holder is not heard.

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
        "with three seats or more another engenho gets it; with one, a person must say so",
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
        "a new pod is placed; one with a volume or a fixed name waits until its machine is known to be gone or shut out",
        "a machine that vanishes gives its pods back"
      ],
      [
        "a volume",
        :engenho,
        "the duty that attaches",
        "its pod ends",
        "the cloud takes it from the old machine first, or it waits",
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
        "a person gives it to another, from the copy, once the old home is ended or shut out",
        "a handover cut at any point leaves one home"
      ],
      [
        "the use of an offer",
        :neighbour,
        "the system that offers it",
        "its notice has passed",
        "the use runs out its notice, then ends",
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

    map((d) -> d[:name], filter((d) -> d[:by] == :every, duties)) #=> [:follow, :serve, :run, :gossip]
"""
def duties()
  map(
    (d) -> {name: d[0], does: d[1], by: d[2], layer: d[3], held: [d[4]]},
    [
      [
        :follow,
        "keeps the whole history, taken from any member that has it",
        :every,
        :truth,
        "every member holds the history and serves the API"
      ],
      [
        :serve,
        "answers the API",
        :every,
        :faces,
        "every member holds the history and serves the API"
      ],
      [
        :run,
        "runs the pods it holds, and says what it sees",
        :every,
        :hands,
        "a machine that vanishes gives its pods back"
      ],
      [
        :gossip,
        "says how it is, and passes on what others say",
        :every,
        :truth,
        "gossip is never an object and never has a version number"
      ],
      [
        :vote,
        "agrees to a write before it counts",
        :seats,
        :truth,
        "a system has one three or five seats and everyone else follows"
      ],
      [
        :order,
        "puts writes in their order",
        :one,
        :truth,
        "a leader that was replaced can change nothing outside"
      ],
      [
        :place,
        "gives each pod to an engenho",
        :one,
        :judgement,
        "two schedulers cannot both place one pod"
      ],
      [
        :reconcile,
        "makes what is seen like what is asked; one hold for each kind",
        :kind,
        :judgement,
        "every duty is taken up by any engenho and none is given by name"
      ],
      [
        :size,
        "claims engenhos and lets them go",
        :one,
        :judgement,
        "a second try at one claim buys one machine"
      ],
      [
        :meet,
        "keeps the tie to one neighbour and its gate",
        :neighbour,
        :truth,
        "one neighbour cannot drown the rest"
      ]
    ]
  )
end

@doc """
reaches: how far each way of knowing goes, and what it promises. The first two are the whole illusion of one etcd: they share one line of numbers, and that line ends at the edge of the system. Gossip ends there too. Past the edge there is news and there are calls, and neither is ever dressed as our own.

    map((r) -> r[:name], filter((r) -> r[:in_history], reaches)) #=> [:kept, :light]
"""
def reaches()
  map(
    fn(r)
      {
        name: r[0],
        is: r[1],
        in_history: r[2],
        between: r[3],
        promises: r[4],
        never: r[5],
        held: r[6]
      }
    end,
    [
      [
        :kept,
        "a write that most seats have on disk",
        true,
        :engenhos,
        "everyone sees it in one order, and with three seats it outlives any one of them",
        "said to be done before that",
        [
          "three voters outlive any one of them",
          "a reader is told how old its answer is"
        ]
      ],
      [
        :light,
        "a write the orderer numbered in memory, under a ceiling the seats kept",
        true,
        :engenhos,
        "the same line of numbers and the same watch; no number goes back",
        "a promise that it outlives the orderer: it is seen again and told again",
        [
          "a version number never goes back though light writes are lost",
          "a watch begun at one member goes on at another"
        ]
      ],
      [
        :gossip,
        "what an engenho says of itself, passed on by any other",
        false,
        :engenhos,
        "it reaches everyone that can be reached, in time",
        "an object, a number, or enough to take a hold from anyone",
        [
          "gossip is never an object and never has a version number",
          "gossip alone takes no hold from anyone",
          "gossip stops at the edge of its system"
        ]
      ],
      [
        :news,
        "what a system tells its neighbour",
        false,
        :systems,
        "whose it is, which number it has there, and how old it is",
        "an order against what is ours, or a word from a third",
        [
          "an offer from a neighbour is shown as its own kind and never as ours",
          "news is told by its maker alone and never passed on"
        ]
      ],
      [
        :call,
        "a question to the system that is the home of what is asked",
        false,
        :systems,
        "what that system would tell anyone who asked it there",
        "an answer made up here when nobody answered",
        [
          "a request is answered by the home of what it asks for",
          "a list over many systems names the ones that did not answer"
        ]
      ]
    ]
  )
end

@doc """
tie: the one life of any two that know each other. It is proven once to begin, and proven again for as long as it lasts: `open` has an end like every other state, so without a fresh proof it wears away by itself, and nobody has to notice. An engenho and its system have one, and so do two systems; `ties` says what each state is for them. Each side keeps its own view, so neither waits for the other to agree; what a side may do in it is in `ties`.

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
      [
        :open,
        "proven, and proven again on a beat; each gives what it promised",
        "3m since the last proof",
        %i[quiet closing],
        :quiet
      ],
      [
        :quiet,
        "no fresh proof; what was given stays, marked old",
        "5m",
        %i[open closing],
        :closing
      ],
      [
        :closing,
        "what was given is taken back in order",
        "15m, or the longest notice that was given",
        [:apart],
        :apart
      ]
    ]
  )
end

@doc """
tie_ends: where a tie may rest. Only apart: open is kept up, never reached for good.

    tie_ends #=> [:apart]
"""
def tie_ends()
  [:apart]
end

@doc """
ties: the two uses of a tie, state by state.

    ties[:engenho][:apart] #=> "in no system; its store is emptied once the system let it go, or a person says so, and never for silence"
"""
def ties()
  {
    engenho: {
      apart: "in no system; its store is emptied once the system let it go, or a person says so, and never for silence",
      proving: "it shows its key and one claim, is given a certificate, and takes the history; it answers nothing",
      open: "a member, equal to every other",
      quiet: "only the system closes this tie, and only while most seats are heard; cut off, an engenho keeps its store, seat and pods, and takes no new work",
      closing: "its seat and duties go to others, then its pods, then its place"
    },
    neighbour: {
      apart: "we may have named it, but it has not named us, or its shapes do not fit",
      proving: "its id, key and shapes are compared with what we declared",
      open: "a neighbour: each asks the other anew every minute, tells its offers, and uses what it was given",
      quiet: "its offers stay, marked old",
      closing: "nothing new starts; uses run out their notice, and its offers go. A release is kept and told until it is answered, even when the tie is apart"
    }
  }
end

@doc """
meeting: how two systems come to a tie and keep it, step by step. Each side takes every step for itself and believes nothing it did not prove. `unless` is what happens when the step fails; no failure leaves a tie standing.

    map((m) -> m[:name], meeting) #=> [:name, :greet, :agree, :prove, :again, :watch, :wear, :end]
"""
def meeting()
  map(
    (m) -> {name: m[0], does: m[1], proves: m[2], unless: m[3], held: m[4]},
    [
      [
        :name,
        "each declares the other by its founding key, told by the people who run it",
        "both want it",
        "apart: one that is not named is not answered",
        ["two systems are neighbours only when both say so"]
      ],
      [
        :greet,
        "each says its id, the key it signs with, what it can read, what it lets out and in, and a question; all of it signed for this one reader",
        "who speaks, and to whom",
        "apart: a word that is changed, old or for another is refused",
        [
          "a system changes its signing key and keeps its id",
          "two systems are neighbours only when both say so"
        ]
      ],
      [
        :agree,
        "each works out the terms from both words by one rule, so nobody decides for the other",
        "the two can work together",
        "apart, and the one refused is told why",
        ["a hello that does not fit is refused with its reason"]
      ],
      [
        :prove,
        "each answers the other's question",
        "it holds its key, names us, and is alive now",
        "proving, then apart when its time is up",
        ["two systems are neighbours only when both say so"]
      ],
      [
        :again,
        "a new question every minute, and the terms are worked out anew with every answer",
        "all of the above is still so",
        "the last proof grows old",
        [
          "two systems are neighbours only when both say so",
          "what two systems agreed is worked out again with every proof"
        ]
      ],
      [
        :watch,
        "each shows the state, the age of the last proof, the terms, and why",
        "a person or a program can see it wear before it is gone",
        "a warning while it is still open",
        ["a tie tells how old its proof is and warns before it closes"]
      ],
      [
        :wear,
        "the state is read from the age of the last proof alone",
        "nothing: this is what happens when nothing is proven",
        "open, quiet, closing, apart, each when its time is up",
        [
          "two systems are neighbours only when both say so",
          "a silent neighbour is withdrawn and nothing inside stops"
        ]
      ],
      [
        :end,
        "a side takes the name away",
        "one no is enough",
        "the other is no longer answered, and the tie wears away there too",
        ["two systems are neighbours only when both say so"]
      ]
    ]
  )
end

@doc """
terms: what two systems settle between them. Both sides work it out by the same rule from the same two words, so there is no vote and no one who decides. With no rule that fits, there is no tie.

    map((t) -> t[:name], terms) #=> [:shape, :offers, :notice, :share, :life]
"""
def terms()
  map(
    (t) -> {name: t[0], each: t[1], agreed: t[2], otherwise: t[3], held: t[4]},
    [
      [
        :shape,
        "the shapes of news it can read",
        "the newest that both can read",
        "apart",
        ["a hello that does not fit is refused with its reason"]
      ],
      [
        :offers,
        "what its policy lets out, and what it lets in",
        "what one lets out and the other lets in",
        "a tie with nothing in it, and it says so",
        ["a system tells its neighbour only what its policy lets out"]
      ],
      [
        :notice,
        "how long before an offer ends it will say so",
        "what the giver says; the user takes it or does not use the offer",
        "the offer is not used",
        ["an offer that is used is not ended before its notice"]
      ],
      [
        :share,
        "how much it will hear and answer",
        "the smaller of the two",
        "the rest waits",
        ["one neighbour cannot drown the rest"]
      ],
      [
        :life,
        "how long a proof is good for, to itself",
        "nothing: each side keeps its own, by its own clock",
        "the stricter side closes first, and the other follows",
        ["two systems are neighbours only when both say so"]
      ]
    ]
  )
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
roads: what carries state, how far, and which classes. The classes are the ones `StateClass` names in engenho-types, and a road refuses a class it may not carry, so a secret cannot be sent by mistake. `loss` is what happens without the road: only the log may stop a decision.

    map((r) -> r[:name], filter((r) -> r[:between] == :engenhos, roads)) #=> [:log, :gossip]
"""
def roads()
  map(
    fn(r)
      {
        name: r[0],
        is: r[1],
        between: r[2],
        carries: r[3],
        loss: r[4],
        held: [r[5]]
      }
    end,
    [
      [
        :log,
        "the history, over QUIC in the binary, sealed between members",
        :engenhos,
        %i[Declared ConsensusMetadata IdentityAndSecrets Observed Derived],
        "no new decision until most seats are back; pods run on",
        "a member takes the history from any other and not only from the leader"
      ],
      [
        :gossip,
        "what engenhos say of themselves, over the same QUIC",
        :engenhos,
        %i[Observed Ephemeral],
        "growing slows to asking again; it never stops",
        "gossip stops at the edge of its system"
      ],
      [
        :bus,
        "NATS, Vector and change capture, delivered by Helm, off until asked for; they reach engenho through its API",
        :systems,
        %i[Observed Derived],
        "nothing inside the system notices; neighbours go quiet",
        "a secret never leaves by the bus"
      ],
      [
        :line,
        "a sealed line from one engenho to another, opened by both and read by nobody between",
        :systems,
        %i[Observed Derived Declared IdentityAndSecrets],
        "it is opened again; a home that was given stays given",
        "a handover goes by its own sealed line, opened by both sides"
      ],
      [
        :content,
        "closures and images by hash, from any engenho that has them",
        :anyone,
        [:Content],
        "the cloud's store or a cache is asked instead",
        "a large value is kept once by its hash"
      ],
      [
        :disk,
        "a volume, held by one machine at a time",
        :pods,
        [:WorkloadData],
        "the pod waits for its volume, or for the copy of it",
        "a volume follows its pod to another machine"
      ]
    ]
  )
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
    fn(e)
      {
        name: e[0],
        says: e[1],
        starts_as: e[2],
        when_changed: e[3],
        held: [e[4]]
      }
    end,
    [
      [
        :admits,
        "which engenhos may open a tie, by claim and by what they prove",
        "none but the first",
        "those now outside are listed, then their ties close one by one",
        "where a system ends is declared and never guessed"
      ],
      [
        :most,
        "how many engenhos, how much store, how many writes",
        "none: measured first",
        "at the band it says it is full, and new namespaces go elsewhere; none is put out",
        "a system says it is full before it is"
      ],
      [
        :homes,
        "which namespaces may have their home here",
        "all made here",
        "those now outside are listed, and handed over when a person says",
        "an edge that is redrawn says what will move before it moves"
      ],
      [
        :neighbours,
        "which systems, by id, under which name; what each is told and what is believed of it",
        "none",
        "a tie opens or closes; what is told changes from the next number on",
        "two systems are neighbours only when both say so"
      ],
      [
        :strangers,
        "what a system we have not named may call",
        "nothing",
        "from the next call on",
        "a far system is called as a stranger and gets only what strangers get"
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
    (l) -> {what: l[0], in: l[1], told: l[2], moves: l[3], held: [l[4]]},
    [
      [
        "running pods, caches",
        :engenho,
        "nothing",
        "never; made again",
        "a machine that vanishes gives its pods back"
      ],
      [
        "an engenho's own key",
        :engenho,
        "nothing",
        "never",
        "a machine joins without holding the system key"
      ],
      [
        "events, logs, numbers",
        :engenho,
        "what policy lets out",
        "never; they leave by the bus",
        "logs and numbers leave by vector and never enter the store"
      ],
      [
        "every hold but a home, and the engenhos and addresses they are about",
        :system,
        "how much room there is",
        "never; made again",
        "what is held is changed only under its newest number"
      ],
      [
        "a namespace and all in it",
        :system,
        "that its home is here",
        "its home is handed over, whole",
        "a namespace moves home and loses no change"
      ],
      [
        "secrets",
        :system,
        "nothing, not even a name",
        "with their namespace, by the sealed line",
        "a secret never leaves by the bus"
      ],
      [
        "volumes",
        :system,
        "nothing",
        "with their namespace, or they stop the move",
        "a namespace moves home and loses no change"
      ],
      [
        "custom kinds, classes, roles for the whole system, webhooks",
        :system,
        "which version it has",
        "never; each system takes its own copy from git",
        "what belongs to no namespace is the same at every home or the move is refused"
      ],
      [
        "who may do what",
        :system,
        "nothing",
        "never; a person's name comes from outside, rights are given here",
        "a person is the same person in every system"
      ],
      [
        "offers",
        :system,
        "what policy lets out",
        "never; told again",
        "a system tells its neighbour only what its policy lets out"
      ],
      [
        "what is declared for all",
        :git,
        "everything",
        "each system takes it when it can, and says so",
        "what is declared for all systems says which ones have it"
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
        ["a system is known by an id made from its founding key and a type it declares"]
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
        "a system stops for good, and says so signed by its founding key alone",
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
        [
          "a machine that leaves is drained first and forgotten after",
          "a machine that left can open no new secret"
        ]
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
        "the new key is told by every road; a key lives for a declared time and is then refused, seen or not",
        ["a system changes its signing key and keeps its id"]
      ],
      [
        :hand_over,
        "a namespace gets another home",
        [:give],
        "the taker lacks a kind it rests on, has the name already, or a volume cannot go",
        "one home or, for a moment, none; never two. A release carries the home's number and is good once, and a copy that is not released to is destroyed",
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

test "no state of a tie lasts by itself but apart"
  assert filter((s) -> s[:late].nil?, tie) ==
    [filter((s) -> s[:name] == :apart, tie)[0]]
end

test "only the sealed line may carry a secret between systems"
  open = filter(
    fn(r)
      r[:between] == :systems and member?(:IdentityAndSecrets, r[:carries])
    end,
    roads
  )
  assert map((r) -> r[:name], open) == [:line]
end

test "losing one engenho never takes the majority once there are three"
  assert filter((n) -> seats(n) - 1 <= seats(n) / 2, range(3, 40)) == []
end

test "gossip carries nothing that decides"
  road = filter((r) -> r[:name] == :gossip, roads)[0]
  assert filter(
    (k) -> member?(k, %i[Declared ConsensusMetadata IdentityAndSecrets]),
    road[:carries]
  ) == []
end

test "the history and gossip both end at the edge of one system"
  assert map(
    (r) -> r[:between],
    filter((r) -> r[:in_history] or r[:name] == :gossip, reaches)
  ) == %i[engenhos engenhos engenhos]
  assert map(
    (r) -> r[:name],
    filter((r) -> r[:between] == :systems, reaches)
  ) == %i[news call]
end
