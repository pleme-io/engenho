@moduledoc """
shiyou/scale: how engenho grows: what one store can hold, what must be built and in which order, and how a system grows and shrinks by whole machines, in any cloud, AWS first.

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
      name: :system,
      holds: "the committed history, claims, membership, the elastic machines",
      writer: :system,
      by: "the elected voters, through one leader",
      asks: "a write to the API"
    },
    {
      name: :release,
      holds: "what runs on the host above the floor",
      writer: :system,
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
        %i[trend idle asked leaving]
      ],
      [:room, "how much is kept free", "0", %i[buffer room stocked asked]],
      [
        :stock,
        "how many machines sleep ready",
        "0",
        %i[buffer stocked waking leaving]
      ],
      [:age, "how old a machine may grow", "14d", %i[drift here leaving]],
      [
        :pace,
        "how many machines may change at once",
        "1, then a tenth",
        %i[drift notice idle leaving]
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
      "a system key",
      "a node name",
      "a store: /var/lib/engenho is empty until the first boot"
    ]
  }
end

@doc """
birth: how a machine proves which claim it answers, weakest proof first. A machine makes its own key, is admitted once against one open claim, and is handed a certificate for itself; it never holds the system's key.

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
        %i[here stocked lost],
        :lost
      ],
      [
        :stocked,
        "booted once, then stopped, waiting to be needed",
        "7d",
        %i[waking leaving],
        :leaving
      ],
      [:waking, "started again from stock", "2m", %i[here lost], :lost],
      [
        :here,
        "it spoke; its tie says how it does, and when that rests apart the machine goes",
        "14d",
        %i[leaving lost],
        :leaving
      ],
      [
        :lost,
        "nothing is heard; the cloud is asked what is true, and only its word makes a machine gone",
        "2m",
        %i[here leaving],
        :leaving
      ],
      [
        :leaving,
        "its tie is closed, then the machine is ended",
        "20m",
        %i[gone lost],
        :lost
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
    list: "every machine that carries this system's id, with its claim",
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
    "one solver sees the whole system; two never pack the same pods",
    "the scaler never waits for a machine it must create in order to run",
    "a new rule only tells what it would do until its telling is right"
  ]
end

@doc """
faces: the kinds a person writes. They are kinds the world already knows, served by engenho itself, so a chart written for them works here unchanged. What Karpenter does not say, engenho adds in its own kind or its own annotations, never by changing what theirs mean.

    map((f) -> f[:kind], faces) #=> %w[NodePool NodeClaim CapacityBuffer System Neighbour Offer Home NodeClass]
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
      kind: "System",
      from: "engenho",
      says: "who this system is, where it ends and how large it may be"
    },
    {
      kind: "Neighbour",
      from: "engenho",
      says: "another system, its key, what is told to it and believed from it"
    },
    {
      kind: "Offer",
      from: "engenho",
      says: "what a neighbour lets us use; written by engenho, never by hand"
    },
    {
      kind: "Home",
      from: "engenho",
      says: "which system holds a namespace, under which number, and how far a handover is"
    },
    {
      kind: "NodeClass",
      from: "engenho",
      says: "which image, network and proof a cloud's machines start with"
    }
  ]
end

@doc """
rungs: the steps in the order they are built, each with what a person can do after it. `owes` is how many debts it has, so one cannot be dropped in silence: paying it or adding one changes this number too.

    length(rungs) #=> 17
"""
def rungs()
  [
    {
      name: :measure,
      owes: 2,
      gives: "the size and speed of one store are known"
    },
    {
      name: :light,
      owes: 10,
      gives: "news stops waiting in line behind decisions"
    },
    {
      name: :keep,
      owes: 8,
      gives: "a store holds far more than its memory, and comes back from a copy"
    },
    {
      name: :face,
      owes: 7,
      gives: "a program written for Kubernetes finds what it was promised"
    },
    {
      name: :inception,
      owes: 9,
      gives: "a system starts from nothing, and a second is introduced to it"
    },
    {
      name: :bind,
      owes: 26,
      gives: "systems hear each other over packaged NATS, Vector and change capture"
    },
    {
      name: :boot,
      owes: 3,
      gives: "one engenho starts on EC2 from our image, and how long it took is known"
    },
    {
      name: :join,
      owes: 18,
      gives: "a second machine joins with the binary we ship"
    },
    {
      name: :reach,
      owes: 3,
      gives: "pods on two machines are one system to each other"
    },
    {name: :leave, owes: 12, gives: "machines come and go and nothing is lost"},
    {
      name: :breathe,
      owes: 14,
      gives: "the system buys and returns its own machines"
    },
    {name: :warm, owes: 5, gives: "room is ready before it is needed"},
    {name: :renew, owes: 5, gives: "a chart changes what machines are made of"},
    {
      name: :span,
      owes: 21,
      gives: "many systems answer as one, and a namespace can move between them"
    },
    {
      name: :reshape,
      owes: 8,
      gives: "a system is split, joined to another or redrawn while it serves"
    },
    {
      name: :split,
      owes: 4,
      gives: "one system writes faster than one log allows"
    },
    {
      name: :etcd_face,
      owes: 2,
      gives: "someone else's control plane keeps its state here"
    }
  ]
end

@doc """
owed: what must be built, in order. `name` is the test that will hold it, `after` what must come first. When a test by that name exists the check says so, and the debt becomes a promise.

    owed[0][:rung] #=> :measure
"""
def owed()
  map(
    (o) -> {rung: o[0], name: o[1], says: o[2], after: o[3]},
    [
      [
        :measure,
        "the store says how fast and how large it can be",
        "Writes a second, delay, memory, disk and time to start, at a thousand, ten thousand and a hundred thousand objects. Every later size is chosen from these.",
        []
      ],
      [
        :measure,
        "a slower store is refused before it ships",
        "The numbers are a check, so a gain stays gained.",
        ["the store says how fast and how large it can be"]
      ],
      [
        :light,
        "every write names the class of each part it writes",
        "What is asked and what is seen differ inside one object, and a node's lease differs from a leader's.",
        []
      ],
      [
        :light,
        "a version number never goes back though light writes are lost",
        "The quorum commits a ceiling, numbers under it are given from memory, and a new leader starts above it.",
        ["every write names the class of each part it writes"]
      ],
      [
        :light,
        "a fact that cannot be seen again is always kept by the quorum",
        "A job that finished, a volume that was bound, an outside id; and a status that allows an act, such as a disruption budget.",
        ["every write names the class of each part it writes"]
      ],
      [
        :light,
        "a watcher that saw a lost light write is told to list again",
        "The number was safe, but its memory holds what the store no longer does.",
        ["a version number never goes back though light writes are lost"]
      ],
      [
        :light,
        "a heartbeat reaches its readers and no quorum log",
        "A node's lease is light. A leader's lease is a decision, and is kept.",
        [
          "a version number never goes back though light writes are lost",
          "a fact that cannot be seen again is always kept by the quorum"
        ]
      ],
      [
        :light,
        "a new leader waits one full silence before it calls a node lost",
        "It has not heard yet, which is not the same as silence.",
        ["a heartbeat reaches its readers and no quorum log"]
      ],
      [
        :light,
        "a status that can be seen again is not kept by the quorum",
        "Load, readiness and conditions are told, and told again after a loss.",
        [
          "a watcher that saw a lost light write is told to list again",
          "a fact that cannot be seen again is always kept by the quorum"
        ]
      ],
      [
        :light,
        "an event is forgotten in time and never kept by the quorum",
        "It is light, with an hour to live.",
        ["a version number never goes back though light writes are lost"]
      ],
      [
        :light,
        "a custom kind says how its state may travel",
        "Strict until its owner says otherwise, so a controller we never met is safe.",
        ["a status that can be seen again is not kept by the quorum"]
      ],
      [
        :light,
        "a setting puts any class back on the strict log",
        "The light way can be turned off without a new binary.",
        ["a status that can be seen again is not kept by the quorum"]
      ],
      [
        :keep,
        "one change writes one change to disk",
        "Today the whole state is written again and again, so a write costs more as the system grows.",
        ["the store says how fast and how large it can be"]
      ],
      [
        :keep,
        "what is stored may be larger than memory",
        "Memory is a cache with a size, not the store.",
        ["one change writes one change to disk"]
      ],
      [
        :keep,
        "a copy of the store is taken while writes go on",
        "In pieces, so a large store does not stop to be copied.",
        ["one change writes one change to disk"]
      ],
      [
        :keep,
        "a watch goes on after a restart",
        "History is on disk for a declared time, so a restart is not a storm of lists.",
        [
          "one change writes one change to disk",
          "a watcher that saw a lost light write is told to list again"
        ]
      ],
      [
        :keep,
        "a large value is kept once by its hash",
        "The object names it, and any engenho that has it can give it.",
        ["one change writes one change to disk"]
      ],
      [
        :keep,
        "a full store refuses new work and still lets things go",
        "Deleting is always possible, and a person is told before it is full.",
        ["the store says how fast and how large it can be"]
      ],
      [
        :keep,
        "an older store opens in a newer engenho and a step back is refused by name",
        "What is on disk says which shape it has.",
        ["one change writes one change to disk"]
      ],
      [
        :keep,
        "a store comes back from its copy outside the system",
        "Losing every voter loses minutes, not the system.",
        ["a copy of the store is taken while writes go on"]
      ],
      [
        :face,
        "an admission webhook is called and its authority is checked",
        "Today one can be made and is never asked, so a guard somebody installed guards nothing.",
        []
      ],
      [
        :face,
        "a custom kind is converted by its own webhook",
        "Two versions of one kind are served, as its owner wrote.",
        []
      ],
      [
        :face,
        "a group served by another server is reached through engenho",
        "Aggregation: the kind is stored today and does nothing.",
        []
      ],
      [
        :face,
        "what an owner made goes when the owner goes, whatever its kind",
        "Pods and replica sets are collected today, and nothing else is.",
        []
      ],
      [
        :face,
        "a token dies with the account or pod it names",
        "Today it lives until its time is up.",
        []
      ],
      [
        :face,
        "a namespace given a share is refused past it",
        "The quota kinds are stored today, and nothing obeys them.",
        []
      ],
      [
        :face,
        "one busy caller cannot starve the rest",
        "Callers wait in their own lines, and leases and nodes go first.",
        ["the store says how fast and how large it can be"]
      ],
      [
        :inception,
        "the first engenho starts with nothing else running",
        "No bus, no registry, no other machine: it holds what it needs to serve and to run its first pod.",
        []
      ],
      [
        :inception,
        "what binds systems is carried and needs no network to start",
        "The bus comes by hash, its charts already rendered, since engenho has no Helm engine of its own yet.",
        ["the first engenho starts with nothing else running"]
      ],
      [
        :inception,
        "a system is made again from git and one sealed key",
        "Git gives what was declared, the copy gives the rest, and the key opens both. Who holds the key is written down.",
        [
          "the first engenho starts with nothing else running",
          "a store comes back from its copy outside the system"
        ]
      ],
      [
        :inception,
        "a system is known by an id made from its founding key and a type it declares",
        "Nobody hands out numbers, and the list of types is open.",
        ["the first engenho starts with nothing else running"]
      ],
      [
        :inception,
        "where a system ends is declared and never guessed",
        "Two systems may share a site, and one may span several.",
        ["a system is known by an id made from its founding key and a type it declares"]
      ],
      [
        :inception,
        "two systems are neighbours only when both say so",
        "Each names the other and knows it by its key.",
        ["a system is known by an id made from its founding key and a type it declares"]
      ],
      [
        :inception,
        "a system changes its signing key and keeps its id",
        "The id comes from a founding key kept away, which signs the one in use.",
        ["a system is known by an id made from its founding key and a type it declares"]
      ],
      [
        :inception,
        "a store that came back never gives a number or a uid twice",
        "It starts above every number it may have given, and a uid names the system that made it.",
        [
          "a store comes back from its copy outside the system",
          "a version number never goes back though light writes are lost",
          "a system is known by an id made from its founding key and a type it declares"
        ]
      ],
      [
        :inception,
        "a system taken out leaves nothing behind in the others",
        "Its offers, its key and its place are withdrawn.",
        ["two systems are neighbours only when both say so"]
      ],
      [
        :bind,
        "the bus hears engenho only through its api",
        "A packaged pod watches and writes as any client does, with its own account. No bus code enters the binary.",
        []
      ],
      [
        :bind,
        "a neighbour is read as anything in kubernetes is watched",
        "All of it, each change, and a mark now and then: no words of our own on the bus.",
        ["the bus hears engenho only through its api"]
      ],
      [
        :bind,
        "a slow bus never slows a write",
        "The bus reads behind the store and is never waited for.",
        ["the bus hears engenho only through its api"]
      ],
      [
        :bind,
        "a change is told again until the bus has stored it",
        "Change capture moves its place only when the bus says stored.",
        ["the bus hears engenho only through its api"]
      ],
      [
        :bind,
        "a change told twice is taken once",
        "Every change has one name, made of who said it, about what, at which version.",
        ["a change is told again until the bus has stored it"]
      ],
      [
        :bind,
        "news that was missed is noticed and asked for",
        "Each stream counts its own news, so a hole is seen and the list is asked for again.",
        [
          "a change is told again until the bus has stored it",
          "a watch goes on after a restart"
        ]
      ],
      [
        :bind,
        "the bus can be emptied and engenho says it all again",
        "The bus keeps news, never truth. Its default settings can lose what it said it stored.",
        ["news that was missed is noticed and asked for"]
      ],
      [
        :bind,
        "engenho signs and checks news and the bus never holds the key",
        "Neighbours and their offers are kinds of ours, and what the bus wrote is not captured again.",
        [
          "the bus hears engenho only through its api",
          "a system is known by an id made from its founding key and a type it declares"
        ]
      ],
      [
        :bind,
        "news is believed for its signature and not for its road",
        "Each system signs what it says, so any road will do.",
        [
          "engenho signs and checks news and the bus never holds the key",
          "two systems are neighbours only when both say so"
        ]
      ],
      [
        :bind,
        "a hello that does not fit is refused with its reason",
        "The id, the shapes each can read and the policy are compared before any news is told.",
        ["news is believed for its signature and not for its road"]
      ],
      [
        :bind,
        "each message is held by a recorded example",
        "The bytes are kept, so a change of shape is seen before a neighbour sees it.",
        ["news is believed for its signature and not for its road"]
      ],
      [
        :bind,
        "one neighbour cannot drown the rest",
        "Each has its own share of what may be told and what may be asked.",
        ["news is believed for its signature and not for its road"]
      ],
      [
        :bind,
        "each system has its own bus and none is the middle of all",
        "Neighbours link their buses; there is nothing everyone depends on.",
        [
          "the bus hears engenho only through its api",
          "two systems are neighbours only when both say so"
        ]
      ],
      [
        :bind,
        "a bench runs many systems and breaks any road between them",
        "Lost, late, twice, out of order, or one way only: every later promise between systems is tested on it.",
        ["news is believed for its signature and not for its road"]
      ],
      [
        :bind,
        "a system tells its neighbour only what its policy lets out",
        "What is let in is chosen the same way, on the other side.",
        ["two systems are neighbours only when both say so"]
      ],
      [
        :bind,
        "an offer from a neighbour is shown as its own kind and never as ours",
        "It says whose it is and how old, so nobody takes a neighbour's word for our history.",
        ["a system tells its neighbour only what its policy lets out"]
      ],
      [
        :bind,
        "an offer that is used is not ended before its notice",
        "This is what two systems may lean on in each other, and nothing more.",
        ["a system tells its neighbour only what its policy lets out"]
      ],
      [
        :bind,
        "a secret never leaves by the bus",
        "The class of a thing decides it, before any policy is asked.",
        ["a system tells its neighbour only what its policy lets out"]
      ],
      [
        :bind,
        "a policy may name a type and a type nobody knows gets the default",
        "A new kind of system can join old ones that have never heard of it.",
        ["a system tells its neighbour only what its policy lets out"]
      ],
      [
        :bind,
        "news is told by its maker alone and never passed on",
        "So nothing can go round, and nothing held grows with systems that are far away.",
        ["two systems are neighbours only when both say so"]
      ],
      [
        :bind,
        "what a neighbour costs does not grow with how many systems there are",
        "A system holds its own neighbours and what they offer, never a list of every system, so there may be any number.",
        ["two systems are neighbours only when both say so"]
      ],
      [
        :bind,
        "a thousand systems cost each one no more than ten do",
        "Measured on the bench: what each holds, says and waits for.",
        [
          "a bench runs many systems and breaks any road between them",
          "what a neighbour costs does not grow with how many systems there are"
        ]
      ],
      [
        :bind,
        "a silent neighbour is withdrawn and nothing inside stops",
        "No vote is ever held between two systems.",
        ["two systems are neighbours only when both say so"]
      ],
      [
        :bind,
        "an older system reads the news of a newer one",
        "News says its shape, and what is not known is passed over, never guessed.",
        ["news is believed for its signature and not for its road"]
      ],
      [
        :bind,
        "logs and numbers leave by vector and never enter the store",
        "They are the most bytes and the least truth.",
        ["the bus hears engenho only through its api"]
      ],
      [
        :bind,
        "systems all started cold at once find each other in any order",
        "None waits for another to be first.",
        [
          "news that was missed is noticed and asked for",
          "two systems are neighbours only when both say so"
        ]
      ],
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
        "the shipped binary can join a system",
        "The mesh is in the binary we ship, not behind a feature.",
        []
      ],
      [
        :join,
        "gossip is never an object and never has a version number",
        "What has a number is history, and what has none is gossip; a reader of the API meets only the first.",
        ["the shipped binary can join a system"]
      ],
      [
        :join,
        "gossip stops at the edge of its system",
        "No engenho hears the gossip of a system it is not in, however near it is.",
        ["the shipped binary can join a system"]
      ],
      [
        :join,
        "what is held is changed only under its newest number",
        "A seat, a duty, a pod, a volume and a home are one kind of thing, with one test for all: what acts looks at the number.",
        ["the shipped binary can join a system"]
      ],
      [
        :join,
        "gossip alone takes no hold from anyone",
        "It may say that one is silent; the history says who holds, and only the seats write that.",
        [
          "what is held is changed only under its newest number",
          "gossip is never an object and never has a version number"
        ]
      ],
      [
        :join,
        "a machine joins without holding the system key",
        "A machine makes its own key and is admitted once, against one claim.",
        ["the shipped binary can join a system"]
      ],
      [
        :join,
        "each proof of birth stops what it says it stops",
        "A token used twice, a token from another machine, and the right machine with the wrong image.",
        ["a machine joins without holding the system key"]
      ],
      [
        :join,
        "an engenho belongs to one system or to none",
        "It is let go by one before it asks another, and what it ran is given back first.",
        ["a machine joins without holding the system key"]
      ],
      [
        :join,
        "one life of a tie is tried for engenhos and for systems",
        "Joining a system and becoming a neighbour are the same five states in one piece of code.",
        [
          "an engenho belongs to one system or to none",
          "two systems are neighbours only when both say so"
        ]
      ],
      [
        :join,
        "an engenho with an old history is emptied before it is let in",
        "A store from another system is never read as this one's.",
        ["an engenho belongs to one system or to none"]
      ],
      [
        :join,
        "an address is given once whichever member is asked",
        "What one member gave and has not yet written is known to it alone today.",
        ["the shipped binary can join a system"]
      ],
      [
        :join,
        "a reader is told how old its answer is",
        "A member that fell behind says so; a strict read asks the majority.",
        ["the shipped binary can join a system"]
      ],
      [
        :join,
        "every member holds the history and serves the API",
        "An elastic machine is a full member from the moment it is admitted.",
        [
          "a machine joins without holding the system key",
          "an address is given once whichever member is asked",
          "a reader is told how old its answer is"
        ]
      ],
      [
        :join,
        "a watch begun at one member goes on at another",
        "One line of numbers behind every door: this is what makes many engenhos look like one etcd.",
        [
          "every member holds the history and serves the API",
          "a watcher that saw a lost light write is told to list again"
        ]
      ],
      [
        :join,
        "a member takes the history from any other and not only from the leader",
        "So the leader sends to the seats alone, and a large system costs it no more than a small one.",
        ["every member holds the history and serves the API"]
      ],
      [
        :join,
        "a service account token is good on every node",
        "One signing key for the system, usable through any member.",
        ["a machine joins without holding the system key"]
      ],
      [
        :join,
        "two schedulers cannot both place one pod",
        "The second is refused by the version it read.",
        ["the shipped binary can join a system"]
      ],
      [
        :join,
        "two versions of engenho share one system while it is upgraded",
        "The history says which rules it was written under.",
        ["the shipped binary can join a system"]
      ],
      [
        :reach,
        "a pod on one machine reaches a pod on another",
        "Each node has its own range of addresses, and the ranges are routed.",
        ["the shipped binary can join a system"]
      ],
      [
        :reach,
        "a service name resolves on every node",
        "The system's DNS runs in the shipped binary.",
        ["a pod on one machine reaches a pod on another"]
      ],
      [
        :reach,
        "logs and exec work whichever node holds the pod",
        "The API finds the node, and the node knows it is the API asking.",
        ["a machine joins without holding the system key"]
      ],
      [
        :leave,
        "a machine that leaves is drained first and forgotten after",
        "Its pods move, then its membership ends, then the machine does.",
        ["a machine joins without holding the system key"]
      ],
      [
        :leave,
        "a machine that vanishes gives its pods back",
        "Its pods are placed elsewhere, and it cannot come back and run them twice.",
        [
          "what is held is changed only under its newest number",
          "the shipped binary can join a system",
          "a new leader waits one full silence before it calls a node lost"
        ]
      ],
      [
        :leave,
        "three voters outlive any one of them",
        "A learner is made a voter when one is missing, and never by itself.",
        ["a machine that leaves is drained first and forgotten after"]
      ],
      [
        :leave,
        "engenhos that all lost each other keep their stores and their seats",
        "Silence never empties a store; when they hear each other again they are the same system.",
        ["three voters outlive any one of them"]
      ],
      [
        :leave,
        "a system has one three or five seats and everyone else follows",
        "Two engenhos have one seat; a sixth vote would only make writes wait.",
        ["three voters outlive any one of them"]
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
        "every duty is taken up by any engenho and none is given by name",
        "When one goes quiet, another holds its duties within a declared time.",
        [
          "any member can be elected a voter and none is named one",
          "what is held is changed only under its newest number"
        ]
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
        [
          "what is held is changed only under its newest number",
          "a machine that vanishes gives its pods back"
        ]
      ],
      [
        :leave,
        "one surviving voter is made the whole by a person's word",
        "The others are shut out first, and what may be lost is told.",
        ["three voters outlive any one of them"]
      ],
      [
        :leave,
        "a leader that was replaced can change nothing outside",
        "What it asks of a cloud or a disk carries a number the newer leader has passed.",
        [
          "three voters outlive any one of them",
          "what is held is changed only under its newest number"
        ]
      ],
      [
        :leave,
        "a machine that left can open no new secret",
        "The key is changed when it goes.",
        ["a machine that leaves is drained first and forgotten after"]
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
        "growing goes on without gossip",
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
        "a woken machine is given a new proof for its claim",
        "Its first token died in minutes, and it may have slept for days.",
        ["a stocked machine wakes on the image its pool names"]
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
        :span,
        "every namespace has one home and any system can name it",
        "It is known by the system that made it and its name, so no two systems ever have to agree on a name.",
        [
          "two systems are neighbours only when both say so",
          "what a neighbour costs does not grow with how many systems there are"
        ]
      ],
      [
        :span,
        "a person is the same person in every system",
        "One source of names, and each system still decides what the name may do.",
        ["two systems are neighbours only when both say so"]
      ],
      [
        :span,
        "a request is answered by the home of what it asks for",
        "Any system takes the request and hands it to the one that decides.",
        [
          "every namespace has one home and any system can name it",
          "a person is the same person in every system"
        ]
      ],
      [
        :span,
        "a list over many systems names the ones that did not answer",
        "Part of an answer is never shown as the whole.",
        ["a request is answered by the home of what it asks for"]
      ],
      [
        :span,
        "a new namespace goes where there is room",
        "Room is what the systems tell each other, and this is what uses it.",
        ["every namespace has one home and any system can name it"]
      ],
      [
        :span,
        "what belongs to no namespace is the same at every home or the move is refused",
        "Custom kinds, classes, roles and webhooks: a namespace rests on them.",
        ["every namespace has one home and any system can name it"]
      ],
      [
        :span,
        "a handover goes by its own sealed line, opened by both sides",
        "A move carries secrets and what was declared, which no news does.",
        ["two systems are neighbours only when both say so"]
      ],
      [
        :span,
        "a namespace moves home and loses no change",
        "Copied, stopped, caught up, handed over; watchers list again, and a volume moves with it or stops the move.",
        [
          "what is held is changed only under its newest number",
          "a request is answered by the home of what it asks for",
          "a copy of the store is taken while writes go on",
          "what belongs to no namespace is the same at every home or the move is refused",
          "a handover goes by its own sealed line, opened by both sides"
        ]
      ],
      [
        :span,
        "a system that came back asks before it acts",
        "It asks each neighbour who holds its homes, takes the next number and has them refuse any up to it, and ends no machine until a person agrees.",
        [
          "a namespace moves home and loses no change",
          "a store that came back never gives a number or a uid twice"
        ]
      ],
      [
        :span,
        "a handover cut at any point leaves one home",
        "The model in the spec tries every order; this tries it with real stores and a power cut.",
        [
          "a system that came back asks before it acts",
          "a namespace moves home and loses no change",
          "a bench runs many systems and breaks any road between them"
        ]
      ],
      [
        :span,
        "a short name is the one here and a long name says which system",
        "Nothing here changes its meaning because a neighbour came.",
        ["every namespace has one home and any system can name it"]
      ],
      [
        :span,
        "a far system is found by a walk of names each hop gives its own",
        "Nobody knows them all; each reads one name and hands on the rest.",
        ["a short name is the one here and a long name says which system"]
      ],
      [
        :span,
        "what a walk finds is believed only if it is the id that was asked for",
        "The id is made from a key, so what was found can prove itself.",
        ["a far system is found by a walk of names each hop gives its own"]
      ],
      [
        :span,
        "a walk that breaks is tried another way",
        "No system on the way is needed by everyone.",
        ["what a walk finds is believed only if it is the id that was asked for"]
      ],
      [
        :span,
        "a far system is called as a stranger and gets only what strangers get",
        "Nothing, unless its edge says so; being found is not being trusted.",
        ["what a walk finds is believed only if it is the id that was asked for"]
      ],
      [
        :span,
        "two systems may use the same addresses and still meet",
        "They meet at a gate that each side owns, so nobody hands out ranges.",
        ["two systems are neighbours only when both say so"]
      ],
      [
        :span,
        "a lost home is opened again elsewhere and the old one cannot come back",
        "From its last copy, by a person's word, and what was lost since is told.",
        [
          "what is held is changed only under its newest number",
          "every namespace has one home and any system can name it",
          "a store comes back from its copy outside the system"
        ]
      ],
      [
        :span,
        "what is declared for all systems says which ones have it",
        "One commit, and a list of who is behind.",
        ["two systems are neighbours only when both say so"]
      ],
      [
        :span,
        "one work is shared over several systems and each knows its share",
        "This is how something grows past one system: declared once, with a share for each.",
        ["what is declared for all systems says which ones have it"]
      ],
      [
        :span,
        "the road between systems is changed by a setting",
        "NATS first; the sealed line in the binary can carry the same news.",
        [
          "news is believed for its signature and not for its road",
          "the shipped binary can join a system"
        ]
      ],
      [
        :span,
        "a pod reaches a service that a neighbour offers",
        "The offer is a name here and a path to there.",
        [
          "a pod on one machine reaches a pod on another",
          "a system tells its neighbour only what its policy lets out",
          "a silent neighbour is withdrawn and nothing inside stops"
        ]
      ],
      [
        :reshape,
        "a system says it is full before it is",
        "Its members, its store and its writes each have a measured limit, and a person is told at the band.",
        ["the store says how fast and how large it can be"]
      ],
      [
        :reshape,
        "an edge that is redrawn says what will move before it moves",
        "The engenhos and namespaces it reaches are listed, then it acts.",
        ["where a system ends is declared and never guessed"]
      ],
      [
        :reshape,
        "an engenho moves to another system and brings no history",
        "Released here, emptied, admitted there: three steps that each stand alone.",
        [
          "an engenho belongs to one system or to none",
          "a machine that leaves is drained first and forgotten after"
        ]
      ],
      [
        :reshape,
        "a system is split by handing over and its quorum is never cut",
        "A new system is made, namespaces are handed over one by one, and engenhos follow.",
        [
          "an engenho moves to another system and brings no history",
          "a handover cut at any point leaves one home",
          "an edge that is redrawn says what will move before it moves"
        ]
      ],
      [
        :reshape,
        "a name held on both sides stops a merge before it starts",
        "All of them are listed, and nothing is renamed or overwritten.",
        ["every namespace has one home and any system can name it"]
      ],
      [
        :reshape,
        "a system that ended is never believed again",
        "Its neighbours remember the end, signed by its founding key alone.",
        [
          "a system changes its signing key and keeps its id",
          "news is believed for its signature and not for its road"
        ]
      ],
      [
        :reshape,
        "two systems become one by handing over and the emptied one is ended",
        "The same steps as a split, the other way; two histories are never mixed.",
        [
          "a system that ended is never believed again",
          "a system is split by handing over and its quorum is never cut",
          "a name held on both sides stops a merge before it starts"
        ]
      ],
      [
        :reshape,
        "every change of systems is run on real engenhos while roads break",
        "Each row of changes in the spec, on the bench, stopped at each step.",
        [
          "a bench runs many systems and breaks any road between them",
          "a system is split by handing over and its quorum is never cut",
          "two systems become one by handing over and the emptied one is ended"
        ]
      ],
      [
        :split,
        "each kind is ordered apart and compared only with its own",
        "Kubernetes compares versions inside one kind, so a kind is the smallest thing with an order of its own.",
        [
          "the store says how fast and how large it can be",
          "three voters outlive any one of them"
        ]
      ],
      [
        :split,
        "a change across two orders is whole or not at all",
        "A volume and its claim are bound in one step today, and they are two kinds.",
        ["each kind is ordered apart and compared only with its own"]
      ],
      [
        :split,
        "each voter leads its share of the orders",
        "One machine's disk stops being the limit of all writes.",
        ["each kind is ordered apart and compared only with its own"]
      ],
      [
        :split,
        "a kind too busy for one order is split and lists as one",
        "The list waits until every part has passed one number.",
        ["each kind is ordered apart and compared only with its own"]
      ],
      [
        :etcd_face,
        "the etcd door knows who is asking",
        "It answers anyone on the machine today, secrets and all.",
        []
      ],
      [
        :etcd_face,
        "a kube apiserver we did not write runs on engenho",
        "Transactions, leases, compaction and copies. It needs one number for all keys, so it lives in a system that is not split.",
        [
          "the etcd door knows who is asking",
          "a version number never goes back though light writes are lost"
        ]
      ]
    ]
  )
end

@doc """
decided: what the operator has settled, newest last.

    length(decided) #=> 13
"""
def decided()
  [
    "a machine is an equal member of its system; gossip stays inside one system, and systems speak where they meet",
    "engenho may ask any cloud for what it needs, directly",
    "spot alone is the default; an auction in the background comes later, as its own system",
    "Karpenter's kinds are the face, and we add to them where we want more",
    "a system may own the network around it, or live in one that others own",
    "the rules of growing are blue inside engenho, set in memory by what git declares",
    "a machine being taken back is left without downtime, by default, with breathe",
    "where a system ends is declared, not fixed; a system joins any number of others, each with its own id and type",
    "systems may be bound together by packaged change capture, NATS and Vector; it need not all be built in",
    "an engenho is one machine that runs the software; what shares one history is an autonomous system",
    "we grow by more engenhos, and how systems form, change their edges, join and speak is designed here, locked and tested",
    "the seats of a system order what is declared there, in one line of numbers; an object has no owner of its own",
    "this spec is about the engenho system; the clusters that run today are not weighed in it"
  ]
end

@doc """
questions: what the operator has not decided. `built_as` is what this spec assumes until then, `against` what else says otherwise.

    questions #=> []
"""
def questions()
  []
end
