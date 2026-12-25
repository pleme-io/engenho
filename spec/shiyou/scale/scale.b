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
      holds: "account, network, roles, the voters' own machines, the image catalog",
      writer: :ether,
      by: "another cluster, through declared infrastructure",
      asks: "a commit that the other cluster applies"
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
      by: "the voters, through one leader",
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

    map((c) -> c[:name], carriers) #=> [:quorum, :mesh, :content, :disk, :outer]
"""
def carriers()
  [
    {
      name: :quorum,
      is: "raft among the voters",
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
      hears: "the cloud taking a machine back",
      does: "claims a replacement first, then drains"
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
      on: true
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
    "pods that must run are never refused to save money",
    "the cheapest source that is ready within the pool's wait is taken",
    "need younger than a machine takes to come may already be answered; it buys nothing twice",
    "a pool grows at 85 percent of use, shrinks at 70, and aims at 80",
    "one solver sees the whole cluster; two never pack the same pods",
    "the scaler never waits for a machine it must create in order to run",
    "a new rule only tells what it would do until its telling is right"
  ]
end

@doc """
faces: the kinds a person writes. They are kinds the world already knows, served by engenho itself, so a chart written for them works here unchanged.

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

    length(rungs) #=> 7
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
    {name: :renew, gives: "a chart changes what machines are made of"}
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
        "a leaf holds only what its own pods need",
        "An elastic machine has no copy of the cluster's history or secrets.",
        ["a machine joins without holding the cluster key"]
      ],
      [
        :join,
        "a service account token is good on every node",
        "One signing key for the cluster, held by the voters.",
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
        "a machine being taken back is replaced before it is drained",
        "Two minutes are enough only if the next one is already coming.",
        [
          "a machine that leaves is drained first and forgotten after",
          "a second try at one claim buys one machine"
        ]
      ],
      [
        :renew,
        "nothing writes a ring outside its own",
        "A chart can ask for another image; it can never edit a running floor.",
        []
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
      ]
    ]
  )
end

@doc """
questions: what the operator has not decided. `built_as` is what this spec assumes until then, `against` what else says otherwise.

    length(questions) #=> 6
"""
def questions()
  [
    {
      asks: "Is an elastic machine a full peer, or a leaf that holds only its own?",
      built_as: "a leaf; the voters are few and named",
      against: "docs/FLEET-DESIGN.md and docs/EVERY-NODE-ONE-CLUSTER.md make every node a full peer"
    },
    {
      asks: "May engenho ask EC2 directly for elastic machines?",
      built_as: "yes, under a committed claim; standing things stay declared",
      against: "the house rule that infrastructure is declared to pangea-operator"
    },
    {
      asks: "Are Karpenter's kinds the face?",
      built_as: "yes, with one kind of our own for the image and network",
      against: "nothing"
    },
    {
      asks: "Which cluster owns the ether of a cloud cluster?",
      built_as: "a cluster that does not run on it",
      against: "nothing"
    },
    {
      asks: "May a pool pay the full price when no cheaper source answers in time?",
      built_as: "yes, up to its ceiling",
      against: "the house default of spot only"
    },
    {
      asks: "Where do the laws of growing live?",
      built_as: "in blue inside engenho, held to breathe's own answers by shared cases",
      against: "breathe has them in Rust"
    }
  ]
end
