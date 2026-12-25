@moduledoc """
shiyou/scale: how engenho grows and shrinks by whole machines, in any cloud, AWS first.

Nothing here is built. What the code does today is in shiyou's `claims`; the
work that closes the gap is `owed`, in the order it can be built.

    first(map((r) -> r[:name], rings)) #=> :ether
"""

@doc """
rings: what a machine is made of, outermost first. Each ring has one writer, named in `writer`, and a writer stands in the same ring or further out, so nothing rewrites what it stands on. `asks` is how an inner ring gets a change from an outer one.

    length(rings) #=> 6
"""
def rings()
  [
    {
      name: :ether,
      holds: "account, network, roles, the first machines, the image catalog",
      writer: :ether,
      by: "whoever the system's ground names, through declared infrastructure",
      asks: "a commit that the ground's owner applies"
    },
    {
      name: :image,
      holds: "the NixOS floor and one engenho, with no name and no secret in it",
      writer: :ether,
      by: "the image build, from one Nix module",
      asks: "a pool names another image; machines are replaced, never edited"
    },
    {
      name: :birth,
      holds: "who this machine is and which claim it answers",
      writer: :ether,
      by: "the cloud, once, when the machine starts",
      asks: "a new machine"
    },
    {
      name: :cluster,
      holds: "the committed history, claims, membership, the elastic machines",
      writer: :cluster,
      by: "the elected voters, through one leader",
      asks: "a write to the API"
    },
    {
      name: :release,
      holds: "what runs on the host above the floor",
      writer: :cluster,
      by: "a node release object, applied by the node itself",
      asks: "a chart that names the release"
    },
    {
      name: :workload,
      holds: "pods, from a Nix closure or an OCI image",
      writer: :workload,
      by: "Helm and git",
      asks: "nothing; it is the innermost"
    }
  ]
end

@doc """
systems: how machines are grouped. An autonomous system is one engenho cluster with one history, and every machine in it is an equal member. Where it ends is declared, never assumed: a site, a region, a tenant, a rack or anything else. A system may have any number of neighbours, of any kind; they meet at a border and gossip there.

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
grounds: who owns what a system stands on: the account, the network, the roles. Every arrangement here is valid, and a system says which one it is in. `may` is all engenho does to that ground, through pangea-operator, which refuses to delete or replace by default.

    map((g) -> g[:name], grounds) #=> [:given, :tended, :own]
"""
def grounds()
  [
    {
      name: :given,
      is: "somebody else owns the network, and we are guests in it",
      by: "their own tools",
      may: "read it, and start machines where it is told to",
      starts: "the names of the network and the role are handed in",
      ends: "its machines are ended; the ground is not ours to end"
    },
    {
      name: :tended,
      is: "a neighbouring system owns it for us",
      by: "pangea-operator on the neighbour",
      may: "ask by commit; the neighbour applies",
      starts: "the neighbour makes the ground, then the first machines",
      ends: "the neighbour ends both"
    },
    {
      name: :own,
      is: "the system controls the network around itself",
      by: "pangea-operator inside it",
      may: "add and change; to remove or replace takes a hand outside",
      starts: "a seed makes the ground and the first machines, then the system adopts both by import, with nothing to change as the proof",
      ends: "it is handed back to a seed or a neighbour first"
    }
  ]
end

@doc """
settings: what a person may turn, each with where it lands. They are declared in git, delivered by Helm, and held in memory as one value: a change is one new generation, taken whole or not at all, without a restart. `moves` names every trigger, source and machine state a change is felt in, so what follows from it is known before it is made.

    first(map((k) -> k[:name], settings)) #=> :buying
"""
def settings()
  map(
    (k) -> {name: k[0], says: k[1], starts_as: k[2], moves: k[3]},
    [
      [
        :buying,
        "which sources may be used",
        "spot",
        %i[spot reserved on_demand asked]
      ],
      [
        :ceiling,
        "the most a pool may hold",
        "none: a pool without one buys nothing",
        %i[waiting trend asked]
      ],
      [
        :band,
        "grow at, shrink at, aim at",
        "85, 70, 80",
        %i[trend idle asked draining]
      ],
      [:room, "how much is kept free", "0", %i[buffer room stocked asked]],
      [
        :stock,
        "how many machines sleep ready",
        "0",
        %i[buffer stocked waking leaving]
      ],
      [:age, "how old a machine may grow", "14d", %i[drift ready draining]],
      [
        :pace,
        "how many machines may change at once",
        "1, then a tenth",
        %i[drift notice idle draining]
      ],
      [
        :patience,
        "how long a pod waits before a dearer source that is on",
        "2m",
        %i[waiting asked]
      ]
    ]
  )
end

@doc """
image: what the one node image must be true to, for every cloud and architecture.

    image[:first] #=> "x86_64-linux"
"""
def image()
  {
    source: "one NixOS module; every format is a rendering of it",
    formats: ["ami", "raw disk", "qcow2"],
    architectures: %w[x86_64-linux aarch64-linux],
    first: "x86_64-linux",
    holds: [
      "a kernel and a floor",
      "one engenho",
      "the closures most pods need, so a first pod waits for no download"
    ],
    never: [
      "a cluster key",
      "a node name",
      "a store: /var/lib/engenho is empty until the first boot"
    ]
  }
end

@doc """
birth: how a machine proves which claim it answers, weakest proof first. A machine makes its own key, is admitted once against one open claim, and is handed a certificate for itself; it never holds the cluster's key.

    map((b) -> b[:proof], birth) #=> [:token, :cloud, :measured]
"""
def birth()
  [
    {
      proof: :token,
      says: "a secret for one claim, good once and for minutes",
      stops: "a machine nobody asked for"
    },
    {
      proof: :cloud,
      says: "a request signed by the machine's own cloud role, checked by the cloud",
      stops: "a stolen token used from another machine"
    },
    {
      proof: :measured,
      says: "the machine's security chip states which image it booted",
      stops: "the right machine running the wrong image"
    }
  ]
end

@doc """
carriers: what moves state between machines, and the classes of state each may carry. The classes are the ones `StateClass` names in engenho-types. `loss` is what happens when the carrier is gone: only the quorum may stop a decision.

    map((c) -> c[:name], carriers) #=> [:quorum, :mesh, :border, :content, :disk, :outer]
"""
def carriers()
  [
    {
      name: :quorum,
      is: "raft among the voters the members elect",
      carries: %i[Declared ConsensusMetadata IdentityAndSecrets],
      says: "what changes who may act or what is bought",
      loss: "no new decision until a majority is back; pods run on"
    },
    {
      name: :mesh,
      is: "QUIC gossip inside the one binary",
      carries: %i[Observed Derived Ephemeral],
      says: "what only tells: load, notices, prices, refused offers",
      loss: "growing slows to asking again; it never stops"
    },
    {
      name: :border,
      is: "gossip between neighbouring systems, through their speakers",
      carries: %i[Observed Derived],
      says: "what one system offers another: services, room, health, and the path the news took",
      loss: "the neighbour's offers are withdrawn; nothing inside stops"
    },
    {
      name: :content,
      is: "closures and images by hash, from any peer that has them",
      carries: [:Content],
      says: "bytes that prove themselves",
      loss: "the cloud's store or a cache is asked instead"
    },
    {
      name: :disk,
      is: "a volume, held by one machine at a time",
      carries: [:WorkloadData],
      says: "what a pod wrote and nobody else can rebuild",
      loss: "the pod waits for its volume, or for the copy of it"
    },
    {
      name: :outer,
      is: "NATS, Vector and change capture, delivered by Helm, off until asked for",
      carries: %i[Observed Derived],
      says: "the mesh's news, kept longer and sent further",
      loss: "nothing inside the cluster notices"
    }
  ]
end

@doc """
machine: the life of one elastic machine. Every state has a time limit and a way out when it passes; `:gone` is the one state to rest in. A limit is the first setting, to be replaced by a measured one.

    first(map((s) -> s[:name], machine)) #=> :wanted
"""
def machine()
  map(
    (s) -> {name: s[0], says: s[1], within: s[2], next: s[3], late: s[4]},
    [
      [
        :wanted,
        "a claim is committed; nothing is bought",
        "30s",
        %i[asked gone],
        :gone
      ],
      [
        :asked,
        "the cloud was asked, with the claim's own name as the token",
        "2m",
        %i[born lost],
        :lost
      ],
      [
        :born,
        "the cloud named a machine; it has not spoken yet",
        "5m",
        %i[admitted stocked lost],
        :lost
      ],
      [
        :stocked,
        "booted once, then stopped, waiting to be needed",
        "7d",
        %i[waking leaving],
        :leaving
      ],
      [:waking, "started again from stock", "2m", %i[admitted lost], :lost],
      [
        :admitted,
        "it proved its claim and is a node, and takes no pods yet",
        "2m",
        %i[ready lost],
        :lost
      ],
      [
        :ready,
        "it takes pods, until its image is too old to keep",
        "14d",
        %i[draining lost],
        :draining
      ],
      [
        :draining,
        "no new pods; the old ones move under their budgets",
        "15m",
        %i[leaving lost],
        :leaving
      ],
      [
        :lost,
        "nothing is heard; the cloud is asked what is true",
        "2m",
        %i[ready leaving],
        :leaving
      ],
      [
        :leaving,
        "pods given back, membership removed, the machine ended",
        "5m",
        [:gone],
        :gone
      ],
      [:gone, "the cloud says it no longer exists", nil, [], nil]
    ]
  )
end

@doc """
ends: the states a machine may rest in.

    ends #=> [:gone]
"""
def ends()
  [:gone]
end

@doc """
triggers: what may ask for a machine or let one go. `hears` is what each reads.

    length(triggers) #=> 7
"""
def triggers()
  [
    {
      name: :waiting,
      hears: "pods no node can take",
      does: "claims what would hold them, packed together, not one by one"
    },
    {
      name: :trend,
      hears: "use climbing towards the limit",
      does: "claims before a pod has to wait"
    },
    {
      name: :clock,
      hears: "a schedule a person wrote",
      does: "raises the floor for a known hour"
    },
    {
      name: :buffer,
      hears: "room asked to be kept free",
      does: "keeps that room, and refills it when it is used"
    },
    {
      name: :notice,
      hears: "the cloud taking a machine back, or saying that it soon may",
      does: "moves its pods with no gap: room first, the new pod ready, then the old one ended"
    },
    {
      name: :drift,
      hears: "a machine on an older image than its pool names",
      does: "replaces a few at a time, the first one alone"
    },
    {
      name: :idle,
      hears: "a machine whose pods fit elsewhere",
      does: "drains it, after waiting longer than a machine takes to come"
    }
  ]
end

@doc """
sources: where room comes from, quickest first. `verbs` are the cloud verbs each needs, `costs` what is paid while it waits, `ready` how soon a pod can run: a guess until `measured` is true.

    map((s) -> s[:name], take(2, sources)) #=> [:room, :stocked]
"""
def sources()
  [
    {
      name: :room,
      is: "free space on a machine already here",
      ready: "1s",
      measured: false,
      costs: "a whole machine",
      verbs: [],
      on: true
    },
    {
      name: :stocked,
      is: "machines booted once and stopped, disks warm",
      ready: "30s",
      measured: false,
      costs: "the disk",
      verbs: %i[launch start stop terminate list],
      on: true
    },
    {
      name: :asleep,
      is: "machines stopped with their memory saved",
      ready: "30s",
      measured: false,
      costs: "the disk and the saved memory",
      verbs: %i[launch start stop terminate list],
      on: false
    },
    {
      name: :reserved,
      is: "capacity already paid for",
      ready: "60s",
      measured: false,
      costs: "the whole price, used or not",
      verbs: %i[offers launch terminate list],
      on: true
    },
    {
      name: :spot,
      is: "spare capacity, cheap, taken back at two minutes' notice",
      ready: "60s",
      measured: false,
      costs: "nothing",
      verbs: %i[offers launch terminate list events],
      on: true
    },
    {
      name: :on_demand,
      is: "the full price, kept as long as wanted",
      ready: "60s",
      measured: false,
      costs: "nothing",
      verbs: %i[offers launch terminate list],
      on: false
    }
  ]
end

@doc """
cloud: the verbs a cloud must answer, and no more. A cloud is a pure blue module that builds each request and reads each reply; one Rust seam signs and sends. A simulated cloud answers the same verbs and is held to the same tests.

    cloud[:start] #=> "wake a stopped machine"
"""
def cloud()
  {
    offers: "which machines can be had, where, at what price",
    launch: "one attempt for one claim; the same claim twice is one machine",
    list: "every machine that carries this cluster's name, with its claim",
    start: "wake a stopped machine",
    stop: "stop one and keep its disk",
    terminate: "end one; ending twice is no error",
    events: "notices of machines being taken back; a hint, never the truth",
    evidence: "check a machine's proof of who it is"
  }
end

@doc """
clouds: who answers the verbs, in the order they are built.

    map((c) -> c[:name], clouds) #=> [:simulated, :aws]
"""
def clouds()
  [
    {
      name: :simulated,
      says: "a cloud in memory that loses, delays and repeats answers on purpose",
      lacks: []
    },
    {
      name: :aws,
      says: "EC2 asked directly: instant fleets, and our own stopped machines",
      lacks: []
    }
  ]
end

@doc """
laws: what growing and shrinking must hold to, in the order they win when two disagree.

    first(laws) #=> "a machine is claimed in the committed history before it is bought"
"""
def laws()
  [
    "a machine is claimed in the committed history before it is bought",
    "a machine no claim explains is ended, and a claim no machine answers is asked again",
    "no pool passes its ceiling; a ceiling reached is told to a person",
    "only a source that is on is bought from; spot alone is on until a person says more",
    "a pod that no source can hold waits, and a person is told; it is never paid for in silence",
    "a machine to be taken back is left with no gap: the new pod is ready before the old one ends",
    "the cheapest source that is ready within the pool's wait is taken",
    "need younger than a machine takes to come may already be answered; it buys nothing twice",
    "a pool grows at 85 percent of use, shrinks at 70, and aims at 80",
    "one solver sees the whole cluster; two never pack the same pods",
    "the scaler never waits for a machine it must create in order to run",
    "a new rule only tells what it would do until its telling is right"
  ]
end

@doc """
faces: the kinds a person writes. They are kinds the world already knows, served by engenho itself, so a chart written for them works here unchanged. What Karpenter does not say, engenho adds in its own kind or its own annotations, never by changing what theirs mean.

    map((f) -> f[:kind], faces) #=> ["NodePool", "NodeClaim", "CapacityBuffer", "NodeClass"]
"""
def faces()
  [
    {
      kind: "NodePool",
      from: "Karpenter",
      says: "what may be bought, and how much"
    },
    {kind: "NodeClaim", from: "Karpenter", says: "one machine, wanted or here"},
    {
      kind: "CapacityBuffer",
      from: "Kubernetes autoscaling",
      says: "room to keep free"
    },
    {
      kind: "NodeClass",
      from: "engenho",
      says: "which image, network and proof a cloud's machines start with"
    }
  ]
end

@doc """
rungs: the steps in the order they are built, each with what a person can do after it.

    length(rungs) #=> 8
"""
def rungs()
  [
    {
      name: :boot,
      gives: "one engenho starts on EC2 from our image, and how long it took is known"
    },
    {name: :join, gives: "a second machine joins with the binary we ship"},
    {name: :reach, gives: "pods on two machines are one cluster to each other"},
    {name: :leave, gives: "machines come and go and nothing is lost"},
    {name: :breathe, gives: "the cluster buys and returns its own machines"},
    {name: :warm, gives: "room is ready before it is needed"},
    {name: :renew, gives: "a chart changes what machines are made of"},
    {
      name: :border,
      gives: "clusters in two places use each other and need each other for nothing"
    }
  ]
end

@doc """
owed: what must be built, in order. `name` is the test that will hold it, `after` what must come first. When a test by that name exists the check says so, and the debt becomes a promise.

    owed[0][:rung] #=> :boot
"""
def owed()
  map(
    (o) -> {rung: o[0], name: o[1], says: o[2], after: o[3]},
    [
      [
        :boot,
        "one module renders the image of every cloud and architecture",
        "The AMI, the raw disk and the qcow2 are one NixOS module, x86_64 first.",
        []
      ],
      [
        :boot,
        "an image holds no key no name and no store",
        "A thousand machines can start from one image and none is another.",
        ["one module renders the image of every cloud and architecture"]
      ],
      [
        :boot,
        "a machine says how long it took from launch to first pod",
        "Every later choice of source is made from this number, so it is measured first.",
        ["one module renders the image of every cloud and architecture"]
      ],
      [
        :join,
        "the shipped binary can join a cluster",
        "The mesh is in the binary we ship, not behind a feature.",
        []
      ],
      [
        :join,
        "a machine joins without holding the cluster key",
        "A machine makes its own key and is admitted once, against one claim.",
        ["the shipped binary can join a cluster"]
      ],
      [
        :join,
        "every member holds the history and serves the API",
        "An elastic machine is a full peer from the moment it is admitted.",
        ["a machine joins without holding the cluster key"]
      ],
      [
        :join,
        "a service account token is good on every node",
        "One signing key for the system, usable through any member.",
        ["the shipped binary can join a cluster"]
      ],
      [
        :reach,
        "a pod on one machine reaches a pod on another",
        "Each node has its own range of addresses, and the ranges are routed.",
        ["the shipped binary can join a cluster"]
      ],
      [
        :reach,
        "a service name resolves on every node",
        "The cluster's DNS runs in the shipped binary.",
        ["a pod on one machine reaches a pod on another"]
      ],
      [
        :reach,
        "logs and exec work whichever node holds the pod",
        "The API finds the node, and the node knows it is the API asking.",
        ["a machine joins without holding the cluster key"]
      ],
      [
        :leave,
        "a machine that leaves is drained first and forgotten after",
        "Its pods move, then its membership ends, then the machine does.",
        ["a machine joins without holding the cluster key"]
      ],
      [
        :leave,
        "a machine that vanishes gives its pods back",
        "Its pods are placed elsewhere, and it cannot come back and run them twice.",
        ["the shipped binary can join a cluster"]
      ],
      [
        :leave,
        "three voters outlive any one of them",
        "A learner is made a voter when one is missing, and never by itself.",
        ["a machine that leaves is drained first and forgotten after"]
      ],
      [
        :leave,
        "any member can be elected a voter and none is named one",
        "Members are scored on what is seen of them; a short life counts against.",
        [
          "every member holds the history and serves the API",
          "three voters outlive any one of them"
        ]
      ],
      [
        :leave,
        "a store comes back from its copy outside the cluster",
        "Losing every voter loses minutes, not the cluster.",
        []
      ],
      [
        :leave,
        "a rule of placement is obeyed or refused, never ignored",
        "Affinity and spread are judged, or the pod says they cannot be.",
        []
      ],
      [
        :leave,
        "a volume follows its pod to another machine",
        "Attach and detach are called, and one machine at a time holds a disk.",
        ["a machine that vanishes gives its pods back"]
      ],
      [
        :breathe,
        "both clouds answer the same tests",
        "The simulated cloud and AWS are held to one contract.",
        []
      ],
      [
        :breathe,
        "a second try at one claim buys one machine",
        "The claim is committed first, and its name is the token the cloud sees.",
        ["both clouds answer the same tests"]
      ],
      [
        :breathe,
        "a machine no claim explains is ended",
        "What the cloud lists and what is claimed are compared, both ways.",
        ["a second try at one claim buys one machine"]
      ],
      [
        :breathe,
        "need already answered buys nothing twice",
        "Machines on their way are counted before more are claimed.",
        ["a second try at one claim buys one machine"]
      ],
      [
        :breathe,
        "a ceiling stops buying and tells a person",
        "The last machine allowed is the last one bought.",
        ["a second try at one claim buys one machine"]
      ],
      [
        :breathe,
        "growing goes on without the mesh",
        "News lost is asked for again; only a lost majority stops a claim.",
        ["a second try at one claim buys one machine"]
      ],
      [
        :breathe,
        "a karpenter pool written elsewhere works here",
        "NodePool and NodeClaim are served in process and mean the same.",
        ["a second try at one claim buys one machine"]
      ],
      [
        :breathe,
        "breathe asks for machines here as it does on karpenter",
        "It mints NodeClaims already; it must need no word changed.",
        ["a karpenter pool written elsewhere works here"]
      ],
      [
        :breathe,
        "with no spot to be had a pod waits and a person is told",
        "On-demand is off until somebody turns it on.",
        ["a second try at one claim buys one machine"]
      ],
      [
        :breathe,
        "a changed setting is one new generation and no restart",
        "Declared in git, held in memory, taken whole or refused whole.",
        ["a second try at one claim buys one machine"]
      ],
      [
        :breathe,
        "a setting tells what it will move before it moves it",
        "The machines and pods it reaches are listed, then it acts.",
        ["a changed setting is one new generation and no restart"]
      ],
      [
        :breathe,
        "a reclaimed machine leaves no gap in any service that can move",
        "The default of every pool: votes and leases go first, new pods are ready, then old ones end.",
        [
          "a machine that leaves is drained first and forgotten after",
          "a second try at one claim buys one machine"
        ]
      ],
      [
        :breathe,
        "room for moved pods is breathed out of the machines already here",
        "Breathe shrinks what is oversized in place, which is quicker than a new machine.",
        ["a reclaimed machine leaves no gap in any service that can move"]
      ],
      [
        :breathe,
        "a pod that cannot move without a gap says so before it is placed on spot",
        "One copy on one disk has a gap; the owner reads it at the start, not at the reclaim.",
        ["a reclaimed machine leaves no gap in any service that can move"]
      ],
      [
        :warm,
        "room kept free covers what arrives while a machine comes",
        "The floor is sized from the measured time and the measured arrivals.",
        [
          "a machine says how long it took from launch to first pod",
          "need already answered buys nothing twice"
        ]
      ],
      [
        :warm,
        "a stocked machine wakes on the image its pool names",
        "Old stock is replaced while it sleeps.",
        [
          "a machine that leaves is drained first and forgotten after",
          "a second try at one claim buys one machine"
        ]
      ],
      [
        :warm,
        "spare room outlives the largest machine that may be taken back",
        "Two minutes are less than a new machine takes, so the room must be there first.",
        ["a reclaimed machine leaves no gap in any service that can move"]
      ],
      [
        :warm,
        "an auction in the background keeps the next offer ready",
        "Its own system, behind breathe's auction seam. Until it exists the cloud's own choice is taken.",
        ["both clouds answer the same tests"]
      ],
      [
        :renew,
        "nothing writes a ring outside its own",
        "A chart can ask for another image; it can never edit a running floor.",
        []
      ],
      [
        :renew,
        "every ground a system can stand on starts and ends cleanly",
        "Given, tended and own are each raised and taken down on the simulated cloud.",
        ["both clouds answer the same tests"]
      ],
      [
        :renew,
        "a system on its own ground cannot remove what it stands on",
        "To delete or replace the ground takes a hand from outside.",
        ["every ground a system can stand on starts and ends cleanly"]
      ],
      [
        :renew,
        "a new image takes one machine before it takes the rest",
        "The first must be ready and stay ready; the image before it is kept.",
        [
          "one module renders the image of every cloud and architecture",
          "a machine that leaves is drained first and forgotten after",
          "a second try at one claim buys one machine"
        ]
      ],
      [
        :renew,
        "a spec edit rebuilds no daemon",
        "The spec is read by people and checks, so it is no input of the binary.",
        []
      ],
      [
        :border,
        "a system is known by an id made from its key and a type it declares",
        "Nobody hands out numbers, and the list of types is open.",
        ["a machine joins without holding the cluster key"]
      ],
      [
        :border,
        "where a system ends is declared and never guessed",
        "Two systems may share a site, and one may span several.",
        ["a system is known by an id made from its key and a type it declares"]
      ],
      [
        :border,
        "two systems are neighbours only when both say so",
        "Each names the other and knows it by its key.",
        [
          "any member can be elected a voter and none is named one",
          "a system is known by an id made from its key and a type it declares"
        ]
      ],
      [
        :border,
        "what a neighbour costs does not grow with how many systems there are",
        "A system holds its own neighbours and what they offer, never a list of every system, so there may be any number.",
        ["two systems are neighbours only when both say so"]
      ],
      [
        :border,
        "a system tells its neighbour only what its policy lets out",
        "What is let in is chosen the same way, on the other side.",
        ["two systems are neighbours only when both say so"]
      ],
      [
        :border,
        "a policy may name a type and a type nobody knows gets the default",
        "A new kind of system can join old ones that have never heard of it.",
        ["a system tells its neighbour only what its policy lets out"]
      ],
      [
        :border,
        "news that has passed through a system is not believed there again",
        "News carries the path it took, so nothing goes round for ever.",
        ["two systems are neighbours only when both say so"]
      ],
      [
        :border,
        "a silent neighbour is withdrawn and nothing inside stops",
        "No quorum ever spans a border.",
        ["two systems are neighbours only when both say so"]
      ],
      [
        :border,
        "a pod reaches a service that a neighbour offers",
        "The offer is a name here and a path to there.",
        [
          "a pod on one machine reaches a pod on another",
          "a system tells its neighbour only what its policy lets out",
          "a silent neighbour is withdrawn and nothing inside stops"
        ]
      ]
    ]
  )
end

@doc """
decided: what the operator has settled, newest last.

    length(decided) #=> 8
"""
def decided()
  [
    "a machine is an equal member of its system; systems gossip at their borders",
    "engenho may ask any cloud for what it needs, directly",
    "spot alone is the default; an auction in the background comes later, as its own system",
    "Karpenter's kinds are the face, and we add to them where we want more",
    "a system may own the network around it, or live in one that others own",
    "the rules of growing are blue inside engenho, set in memory by what git declares",
    "a machine being taken back is left without downtime, by default, with breathe",
    "where a system ends is declared, not fixed; a system joins any number of others, each with its own id and type"
  ]
end

@doc """
questions: what the operator has not decided. `built_as` is what this spec assumes until then, `against` what else says otherwise.

    questions #=> []
"""
def questions()
  []
end
