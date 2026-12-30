@moduledoc """
shiyou/words: how engenho keeps its words from growing apart. A word has one meaning inside an edge, and one owner; what crosses the edge is translated in one named place. The words themselves are in `glossary` of `shiyou/system`. Here is what is allowed to look alike, and why; anything else that does is told by the check.

    map((o) -> o[:from], take(1, borrowed)) #=> ["Kubernetes"]
"""

@doc """
borrowed: whose words come in over the edge, when theirs wins, and where the two are held side by side.

    length(borrowed) #=> 4
"""
def borrowed()
  map(
    (o) -> {from: o[0], wins: o[1], held: o[2]},
    [
      [
        "Kubernetes",
        "always, for a kind, a field or a state somebody else reads",
        "the column `kubernetes` of the glossary"
      ],
      [
        "a contract of the world: CNI, CSI, CRI, OCI, etcd",
        "inside the crate that speaks it, and no further",
        "that crate"
      ],
      [
        "a vendor whose files engenho writes, such as Cilium, Traefik or nginx",
        "in the file, never in the type that asks for it",
        "`engenho-types/src/emission.rs`"
      ],
      [
        "whoever runs on engenho",
        "never: what they call a thing is theirs, like the name one system gives another",
        "their own repository"
      ]
    ]
  )
end

@doc """
shared: the words that are a table in one part of the spec and a row in another, with the one meaning they have in both. A word whose two meanings cannot be said in one line is not shared, it is two words.

    map((s) -> s[:word], take(1, shared)) #=> [:cloud]
"""
def shared()
  map(
    (s) -> {word: s[0], means: s[1]},
    [
      [:cloud, "somebody else's machines, asked for over their API"],
      [:ends, "where the life of a thing stops, as a state or as a time"],
      [
        :faces,
        "what others see of engenho: an API, or the kinds written in it"
      ],
      [:hands, "what does the work, where the brain only decides"],
      [:inception, "how the first system starts from nothing"],
      [:machine, "one computer that can be started and ended, real or virtual"],
      [:name, "what a thing is called"],
      [:record, "what was seen, chained by hash and signed"]
    ]
  )
end

@doc """
twins: the types with the same cases under two names. `setting` is a choice and the part that takes it, in crates that must not see each other; `apart` is the same cases with another meaning; `owed` is one meaning that should have one name. The list may only get shorter.

    distinct(map((t) -> t[:stands], twins)) #=> [:owed, :setting, :apart]
"""
def twins()
  map(
    (t) -> {names: t[0], stands: t[1], why: t[2]},
    [
      [
        %w[AdmissionWebhooks Asks HolderCheck NativeSecurity TokenHolders],
        :owed,
        "how hard a rule is held: off, audit, enforce"
      ],
      [
        %w[CaBound CaFact CertFact FileFact],
        :owed,
        "what was found on disk: there, not there, not readable"
      ],
      [
        %w[FakeIngressEvent FakeNpEvent FakeRouterEvent],
        :owed,
        "what a backend in a test was told"
      ],
      [%w[HttpMethod HttpMethod], :owed, "an HTTP method"],
      [%w[Verb Verb], :owed, "what is done to an object over the API"],
      [%w[Subresource Subresource], :owed, "a subresource of the API"],
      [%w[CrdScope Scope], :owed, "whether a kind lives in a namespace"],
      [%w[CiliumDirection Direction], :owed, "into a pod or out of it"],
      [%w[BindSource BoundSource], :owed, "what a mount is made from"],
      [%w[TaskStop TaskStop], :owed, "how a task of ours ended"],
      [
        %w[ConsistencyTier ConsistencyTierKind],
        :setting,
        "how a write travels"
      ],
      [%w[NewestReads NewestReads], :setting, "who answers for the newest"],
      [%w[FailureReasons HealthReasons], :setting, "whether a reason is told"],
      [%w[BatchProtobuf BatchProtobuf], :setting, "whether it is served"],
      [%w[CustomResourceSchema Enforcement], :setting, "how a schema is held"],
      [%w[StoreShape StoreShape], :setting, "how the store lies on disk"],
      [%w[KeptClass LightClass], :setting, "what is written lightly"],
      [
        %w[NativeWorkloads WorkloadLifetime],
        :setting,
        "whether a pod outlives us"
      ],
      [
        %w[DeletionGeneration DeletionGeneration],
        :setting,
        "what a deletion counts"
      ],
      [%w[Collects OwnerCollection], :setting, "whose orphans are collected"],
      [
        %w[Patch PatchBody PatchType],
        :apart,
        "a patch, its body and its media type"
      ],
      [%w[Endpoint Peer], :apart, "where one calls, and who is calling"],
      [%w[IngressError RouterError], :apart, "two backends that can refuse"],
      [%w[FailureClass RetryClass], :apart, "why it failed, and what follows"],
      [%w[ChangeKind TxnOp], :apart, "what happened, and what is asked"],
      [%w[Verificacao VerificacaoKind], :apart, "a check, and its name alone"]
    ]
  )
end

test "no word is shared twice and no pair of twins is told twice"
  assert distinct(map((s) -> s[:word], shared)) == map((s) -> s[:word], shared)
  assert distinct(map((t) -> t[:names], twins)) == map((t) -> t[:names], twins)
end
