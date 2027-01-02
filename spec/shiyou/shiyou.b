@moduledoc """
shiyou (仕様, a specification): what engenho is, written once: the layers its crates belong to, what it promises, what is true of the code today, what is owed, and which document speaks for what.

A change to engenho starts here, and the code is then brought to agree.
`shiyou/scale` is the part about growing and shrinking by machines. What is
wanted and not built is in `owed`, so nothing here reads as done before it is.

    name #=> "engenho"
"""

@doc """
name: what this spec is of.

    name #=> "engenho"
"""
def name()
  "engenho"
end

@doc """
law: the few sentences every change to engenho is judged by.

    length(law) #=> 9
"""
def law()
  [
    "engenho is one binary; a second daemon is a fact about the world, never a need",
    "the Kubernetes API is the contract, and everything under it is ours",
    "blue decides from facts and reaches nothing; Rust gathers the facts and applies the verdict",
    "what changes who may act is committed by a quorum; what only tells travels on the fabric",
    "what can be merged later is told, told again and compared until all agree; only what cannot be merged waits for one order",
    "not seen is its own answer, never read as healthy, absent or zero",
    "every byte has a class, and every class has a way back",
    "a thing has one writer, and the writer stands outside it",
    "what engenho can do is a setting that a chart can turn; a new one starts where nothing changes"
  ]
end

@doc """
layers: the crates by the layer they belong to, in the order a request falls through them. `parts` are workspace members, `hears` the layers a crate's normal dependencies may reach besides its own, `gives` what the layer hands on. A crate belongs to one layer.

    map((l) -> l[:name], take(2, layers)) #=> [:ground, :settings]
"""
def layers()
  [
    {
      name: :ground,
      gives: "kinds, wire formats, content addresses and the blue engine, as plain values",
      parts: %w[
        engenho-types
        engenho-substrate
        engenho-substrate-core
        engenho-kube-proto
        engenho-control-types
        engenho-serve
        engenho-blue
      ],
      hears: []
    },
    {
      name: :settings,
      gives: "what a node was told to be, typed and checked before anything opens",
      parts: %w[
        engenho-config
        engenho-cluster-config
        engenho-cluster-config-render
      ],
      hears: [:ground]
    },
    {
      name: :truth,
      gives: "one ordered history of every object, and how nodes agree on it",
      parts: %w[engenho-store engenho-etcd engenho-teia engenho-revoada],
      hears: %i[ground settings]
    },
    {
      name: :seams,
      gives: "the contracts others plug into: network, volumes, units, a client",
      parts: %w[engenho-cni engenho-csi engenho-unit engenho-kube-client],
      hears: [:ground]
    },
    {
      name: :judgement,
      gives: "what should happen next: placement, reconciliation, git",
      parts: %w[engenho-scheduler engenho-controllers engenho-gitops],
      hears: %i[ground settings truth seams]
    },
    {
      name: :hands,
      gives: "pods running on this machine",
      parts: ["engenho-kubelet"],
      hears: %i[ground settings truth seams judgement]
    },
    {
      name: :faces,
      gives: "every way to ask: the Kubernetes API, the control API, MCP",
      parts: %w[
        engenho-apiserver
        engenho-control-server
        engenho-control-client
        engenho-mcp
      ],
      hears: %i[ground settings truth seams judgement]
    },
    {
      name: :whole,
      gives: "the daemon: every part constructed, started, watched and stopped",
      parts: %w[engenho-runtime engenho],
      hears: %i[ground settings truth seams judgement hands faces]
    },
    {
      name: :makers,
      gives: "programs that ask engenho as any client does, and ship in no daemon",
      parts: %w[engenho-environment engenho-bus],
      hears: %i[ground seams]
    },
    {
      name: :bench,
      gives: "oracles, generators and drafts that ship in no daemon",
      parts: %w[
        engenho-diff
        engenho-oracle
        engenho-kube-codegen
        engenho-substrate-props
        engenho-substrate-incubator
        engenho-sui-typescape
        engenho-fonte
        engenho-fonte-cli
      ],
      hears: %i[ground settings truth seams judgement hands faces whole]
    }
  ]
end

@doc """
promises: what engenho already keeps, each held by the test whose name it carries. This is the start of the list, not all engenho does: a promise joins when someone needs to rely on it.

    promises[0][:layer] #=> :truth
"""
def promises()
  map(
    (p) -> {layer: p[0], name: p[1], says: p[2]},
    [
      [
        :truth,
        "an identical put keeps its resource version and commits nothing",
        "A write that changes nothing makes no history."
      ],
      [
        :truth,
        "a store that came back never gives a number or a uid twice",
        "It starts above every number it may have given, also when it came back before from the same copy, and a uid is made of its number."
      ],
      [
        :truth,
        "a uid names the system that made it",
        "Two systems that make the same object at the same number make two uids, once each has said who it is. What was made before that keeps the uid it has."
      ],
      [
        :truth,
        "one change writes one change to disk",
        "A write costs what it changes, however much the store holds. A store may still be kept as one image, where that is asked for."
      ],
      [
        :truth,
        "a member that lost its disk comes back and nothing committed is lost",
        "In every order of answers, elections and writes among three members, it votes for nobody before it is filled again."
      ],
      [
        :truth,
        "a tie holds in every order of what both sides hear",
        "It is open only while the other speaks, heals from any state, and no old word holds it."
      ],
      [
        :truth,
        "a system is made again from git and one sealed key",
        "Git gives what was declared, a copy gives the rest, and the key of one holder opens both. Who holds it stands beside the copies. A machine that lacks the key begins no other system."
      ],
      [
        :truth,
        "every catalog kind has a class",
        "Every stored kind says how it comes back after a loss."
      ],
      [
        :truth,
        "a node with seeds boots as a learner serves what the leader wrote and its own writes reach the leader",
        "A second node can join, follow and write through the leader."
      ],
      [
        :truth,
        "seeds without the quic fabric are refused",
        "An engenho told to join a system over a fabric that reaches none says so instead of running alone in silence."
      ],
      [
        :truth,
        "the store says how fast and how large it can be",
        "Writes a second, delay, memory, disk and time to start, at a thousand, ten thousand and a hundred thousand objects. Every later size is chosen from these."
      ],
      [
        :truth,
        "a slower store is refused before it ships",
        "`store-size` measures both forms and fails past a limit: bytes written for each write, memory for each object, and wide limits on time."
      ],
      [
        :truth,
        "a store of records writes only what changed",
        "Where a node asks for it, each object is its own record on disk. The whole state in one piece is still the default."
      ],
      [
        :truth,
        "every write names the class of each part it writes",
        "What is asked and what is seen differ inside one object, and a node's lease differs from a leader's. A status that cannot be seen again is told apart from one that can."
      ],
      [
        :truth,
        "a version number never goes back though light writes are lost",
        "The quorum commits a ceiling, numbers under it are given from memory, and a new leader starts above it."
      ],
      [
        :truth,
        "a fact that cannot be seen again is always kept by the quorum",
        "A job that finished, a volume that was bound, an outside id; and a status that allows an act, such as a disruption budget."
      ],
      [
        :truth,
        "what a machine says of itself once is kept by the quorum",
        "Its address, its kubelet port and its size. Lost, they cut its pods off from the others."
      ],
      [
        :truth,
        "a machine whose address is not on its node says it again",
        "A write that failed is made again, and later it looks whether its address is still there. A node that was deleted is not made again."
      ],
      [
        :truth,
        "a watcher that saw a lost light write is told to list again",
        "The number was safe, but its memory holds what the store no longer does."
      ],
      [
        :truth,
        "a heartbeat reaches its readers and no quorum log",
        "A node's lease is light. A leader's lease is a decision, and is kept."
      ],
      [
        :truth,
        "a new leader waits one full silence before it calls a node lost",
        "It has not heard yet, which is not the same as silence."
      ],
      [
        :truth,
        "a status that can be seen again is not kept by the quorum",
        "Load, readiness and conditions are told, and told again after a loss. A kept write on the same object carries what it was made on."
      ],
      [
        :truth,
        "an event is forgotten in time and never kept by the quorum",
        "It is light, with an hour to live."
      ],
      [
        :truth,
        "a custom kind says how its state may travel",
        "Its definition carries `engenho.io/status-seen-again`: `all`, or `all but` the fields that are facts. Strict until its owner says so."
      ],
      [
        :truth,
        "a setting puts any class back on the strict log",
        "`runtime.kept_classes` names heartbeats, events, statuses or custom statuses, and `runtime.light_room` turns the whole way off."
      ],
      [
        :truth,
        "what clients saw is judged against one order",
        "Clients write, read and watch while links are cut and leaders change. Each write has its own number, so every answer can be checked against the order the members ended with."
      ],
      [
        :truth,
        "a leader that no quorum answers takes no light write",
        "The others may have chosen a new one. Its lease is counted from the append it sent, and ends before theirs. The judge found this."
      ],
      [
        :truth,
        "a member that stops and starts again under faults loses nothing",
        "The judged runs also stop members and start them on the disk they had. A member that just started votes for nobody until the lease it may owe is over."
      ],
      [
        :truth,
        "a member that stalls and wakes writes nothing as leader",
        "It slept while another was chosen, and still believes that it leads. The judged runs make a member stand still in the middle of its work."
      ],
      [
        :truth,
        "a clock that jumps breaks no promise",
        "A leader counts its lease on a clock that nobody sets and that goes on while the machine sleeps, so a lease may end early and never late."
      ],
      [
        :truth,
        "a node whose clock is wrong is judged by the clock of who looks",
        "A renewal counts from the moment it was seen, so a node whose clock is years off is well while it renews, and lost once it is silent."
      ],
      [
        :truth,
        "a disk that lies or fills up loses no kept write",
        "The judged runs give one member at a time a disk that is older, empty, torn or full. It asks the others whom they follow, is filled by that leader, and votes again only then. Two such members at once, or one while the leader is gone, may lose what only they held."
      ],
      [
        :truth,
        "members join and leave while the judge looks on",
        "The judged runs hold four engenhos and three seats. One is let go, forgets everything and stands outside, and another takes its seat, under the same faults."
      ],
      [
        :truth,
        "the judge names a planted fault",
        "A judge that never says no proves nothing."
      ],
      [
        :judgement,
        "a cluster controller stands by on a learner and runs on the leader",
        "One copy of each cluster loop acts at a time."
      ],
      [
        :judgement,
        "the unschedulable condition is pod scheduled false",
        "A pod no node can take says so, in the condition a scaler reads."
      ],
      [
        :judgement,
        "a cordoned node is rejected as cordoned not as tainted",
        "A cordoned node takes no new pod, and the reason is the true one."
      ],
      [
        :hands,
        "a pod that runs goes on whatever its spec lacks by then",
        "A daemon that starts again takes over what the runtime recorded for the pod, and then judges what the pod names. A ConfigMap that is gone holds back a container that starts, not one that runs."
      ],
      [
        :judgement,
        "a pod that asks for its network to be enforced does not start where it is not",
        "A node that holds no network policy says so and runs the pod. One that carries `kakoi.pleme.io/network` starts only where its network is enforced, whatever the node enforces otherwise."
      ],
      [
        :hands,
        "a pod has a network of its own",
        "Where `networking.native_pods` is `own`, a native pod has an interface, ports and an address of its own, out of its node's range, and keeps them while engenho starts again. The setting starts as `host`."
      ],
      [
        :hands,
        "what a network policy forbids does not pass",
        "Where `networking.policy` is `enforce`, the rules of a pod with a network of its own are in the kernel before its first program runs, and follow the policies, pods and namespaces afterwards. Rules that somebody else empties or adds to are written again, and the log says so. The setting starts as `computed`, and then the policy says that nothing holds it."
      ],
      [
        :truth,
        "a pod with no way out cannot ask for a name outside either",
        "A name is a way out: what is asked reaches whoever answers. A pod that may send only to the system is refused every name that is not the system's, and a pod whose network is not its machine's does not see the machine's own name sockets."
      ],
      [
        :truth,
        "a plugin of the machine links a pod",
        "Where the setting says so, the CNI plugins that the machine's own file names make the interface of a native pod and give its address, and the same plugins take it away. Without such a file the pod does not start and says why."
      ],
      [
        :truth,
        "every setting of the network of a pod is turned from the chart and starts where nothing changes",
        "The settings, the option of the module, the value of the chart and the spec are compared, name by name."
      ],
      [
        :judgement,
        "a nix image needs the native runtime and any other image needs oci",
        "What a pod needs is read from its image, never written by hand."
      ],
      [
        :judgement,
        "a stale lease moves the stored node to unknown with a new revision and an event",
        "A silent node is told as unknown, once, where everyone can see it."
      ],
      [
        :faces,
        "a spent budget is a 429 naming it",
        "A disruption budget stops an eviction and is named in the refusal."
      ],
      [
        :faces,
        "the api returns a decrypted secret after a restart",
        "Secrets are sealed on disk and still readable after a restart."
      ],
      [
        :hands,
        "an outliving backend adopts running workloads",
        "The daemon can be replaced while its pods run on, where a node asks for that."
      ],
      [
        :truth,
        "what an owner made goes when the owner goes whatever its kind",
        "A delete says whether it goes first, goes behind, or stays; a node may only log it while it is brought across."
      ],
      [
        :truth,
        "a group served by another server is reached through engenho",
        "It is told who asks by engenho alone, under a certificate no other caller can hold; a group engenho serves itself cannot be given away."
      ],
      [
        :truth,
        "an exec on a group served by another server is carried",
        "The connection is taken over at both ends, and its bytes go both ways unread; the caller's token stays here."
      ],
      [
        :truth,
        "the schemas of a group served by another server are shown",
        "The OpenAPI documents hold them beside engenho's own, which has the last word on a name; custom kinds have theirs too."
      ],
      [
        :truth,
        "a custom kind is converted by its own webhook",
        "Its versions are one set of objects, each kept once; a version that cannot be converted is refused and never relabelled."
      ],
      [
        :truth,
        "an admission webhook is called and its authority is checked",
        "Whoever writes, a controller too; a node may only log what one would have said while it is brought across."
      ],
      [
        :truth,
        "a webhook is asked about a status and an exec",
        "And about a scale, an eviction and a token: what is written or opened under an object is put to the guards whose rules name that part."
      ],
      [
        :truth,
        "a policy written as expressions is enforced",
        "`ValidatingAdmissionPolicy`, judged in the process; a warning reaches whoever asked."
      ],
      [
        :truth,
        "a policy written as expressions may change an object",
        "A `MutatingAdmissionPolicy`, before the webhooks are asked: merged as an apply merges, or a JSON patch."
      ],
      [
        :truth,
        "a webhook is asked about a status engenho writes itself",
        "What the kubelet, the scheduler and the controllers write into one is put to it, under upstream's names for them."
      ],
      [
        :hands,
        "a full store refuses new work and still lets things go",
        "With less than the declared room left on its disk, what makes or grows an object is refused by name, and a person is told before that."
      ],
      [
        :hands,
        "the shipped binary can join a system",
        "The mesh is in it, off until a config names the system and where to bind."
      ],
      [
        :hands,
        "two schedulers cannot both place one pod",
        "Each writes against the version it read, so the second is refused and looks again."
      ],
      [
        :truth,
        "a rule of placement is obeyed or refused and never ignored",
        "Affinity, spread and gates are judged by whoever places a pod, and a rule nobody can read refuses every node by name."
      ],
      [
        :engenho,
        "a machine joins without holding the system key",
        "It makes its own keys and shows one claim, which one machine can use; a member that holds the system's key signs for it, and what was signed is kept."
      ],
      [
        :engenho,
        "every member holds the history and serves the API",
        "One that was let in by a claim is a full member: what was written before it came, at it, and at another reads alike at both."
      ],
      [
        :engenho,
        "a service account token is good on every node",
        "The key they are signed with is one for the system, and a machine is told it when it is let in."
      ],
      [
        :engenho,
        "a native pod runs as an account its machine has",
        "`runtime.native_accounts` names the range. An engenho in a container has fewer accounts than a whole machine."
      ],
      [
        :engenho,
        "a pod with users of its own is root inside and nobody outside",
        "`hostUsers: false` on a machine that names ids for it in `runtime.native_users`. It needs no root grant, and stays enclosed."
      ],
      [
        :engenho,
        "a pod divides the resources it was given",
        "One that carries `kakoi.pleme.io/resources: divide` and has users of its own holds a tree below its limits, so an engenho inside it can limit its own pods. It can not raise what it was given."
      ],
      [
        :engenho,
        "the binary we ship is judged from outside",
        "Clients ask through the Kubernetes and the etcd door while each member is killed, stands still and hears nobody. Knossos, which we did not write, finds one order that explains every answer."
      ],
      [
        :engenho,
        "a machine under test is a pod of engenho",
        "An engenho runs in a pod of another one, bounds its own pods and comes back after a kill. It answers as the same engenho does on a machine the builder makes."
      ],
      [
        :engenho,
        "a machine that leaves is drained first and forgotten after",
        "Deleting its Node starts it: its pods go under their budgets, then its daemons, then its membership; it learns that it left, stops what still runs, and its key opens nothing again."
      ],
      [
        :engenho,
        "three voters outlive any one of them",
        "One of three is killed: the others take the next write and hold every one before it, a follower that has caught up takes its seat, and one more can be killed."
      ],
      [
        :engenho,
        "a system has one three or five seats and everyone else follows",
        "The leader gives them out: one while there are fewer than three members, three then, and five only where that is asked for."
      ],
      [
        :engenho,
        "a seat is handed over and there is never one too few",
        "The new voter has caught up before it is counted, and a leader that leaves names the next one, which leads before the old seat is gone."
      ],
      [
        :engenho,
        "two versions of engenho share one system while it is upgraded",
        "Every machine of the older one is replaced by one of the newer, one by one, while a client writes: both take its writes, and none that was promised is lost."
      ],
      [
        :engenho,
        "a system of one is upgraded through a second",
        "The second follows and is given the one seat, and then the first goes. Asked to go while it is alone, it stays and serves."
      ],
      [
        :engenho,
        "logs and exec work whichever node holds the pod",
        "The API reaches the kubelet of another machine over the mesh, where each has shown its key. A kubelet's port is open to its own machine alone."
      ],
      [
        :engenho,
        "a watch begun at one member goes on at another",
        "One line of numbers behind every door. A member that is a moment behind the number it is given waits for it before it says anything."
      ],
      [
        :engenho,
        "a new machine is ready before the one it replaces is asked to go",
        "One more is made, never one fewer, and an upgrade that stops half way is a whole system. The new machine names the one whose place it takes, and asks once."
      ],
      [
        :engenho,
        "a pod on one machine reaches a pod on another",
        "Each node has its own range of addresses and routes to the others'. Nothing is wrapped, and a pod sees who asked it."
      ],
      [
        :engenho,
        "a service name resolves on every node",
        "Every daemon answers from its own copy of the history. A name that is not the system's is asked of the machine's own resolver."
      ],
      [
        :truth,
        "a controller that read an object before its delete does not undo it",
        "It writes only the part it says, and only on what it read; a delete in between stands."
      ],
      [
        :engenho,
        "a machine that vanishes gives its pods back",
        "Its pods leave the Services when it falls silent and are placed elsewhere after the time each allows. One that must be alone under its name waits until the machine answers, or a person deletes its Node. A machine that comes back starts nothing before it has heard what is asked of it."
      ],
      [
        :engenho,
        "a pod is held by its machine until that machine lets it go",
        "A delete marks the pod; its record, and with it its name, is free only when its containers have stopped. `--force` waits for no machine."
      ],
      [
        :engenho,
        "a machine that leaves is replaced before its pods end",
        "Its set starts another pod first and ends this one once enough others are ready; a pod a Service sends to still serves until every machine has heard, and its preStop hook ends before it is stopped."
      ],
      [
        :engenho,
        "no client is refused while a whole system is upgraded",
        "Every machine of three is replaced in turn; reads, writes, a watch and requests to a Service from every machine go on through all of it, and the record of each is read at the end."
      ],
      [
        :engenho,
        "engenhos that all lost each other keep their stores and their seats",
        "Three machines hear nothing of each other for longer than any lease lasts: none writes, none takes the silence for a goodbye, and afterwards they are the same members with the same seats."
      ],
      [
        :engenho,
        "any member can be elected a voter and none is named one",
        "The leader chooses on what is seen of each: in another place first, then no machine its cloud may take back, then the one longest ready."
      ],
      [
        :engenho,
        "one surviving voter is made the whole when a person says so",
        "The person names every other voter as gone for good, and one that answers makes it no. The others are shut out first, what may be lost is told, and one that comes back is told it was let go."
      ],
      [
        :engenho,
        "an engenho belongs to one system or to none",
        "A machine told to be in another system is refused while the first still has it. That one lets it go, its pods end, and only a claim it has not used yet lets it in again."
      ],
      [
        :engenho,
        "an engenho with an old history is emptied before it is let in",
        "Its store, its pods, its key and what its old system signed are set aside and kept, so nothing of one system is ever read as another's."
      ],
      [
        :engenho,
        "a machine that left can open no new secret",
        "The key that service account tokens are signed with is changed before it goes, and the old one ends; its certificates end with its membership, and so does what it still reads."
      ],
      [
        :engenho,
        "a volume follows its pod to another machine",
        "Attach and detach are called. A disk that one machine may hold is given to the next only after the last says that nothing there mounts it, or is said to be off."
      ],
      [
        :truth,
        "a leader that was replaced can change nothing outside",
        "Before each change outside the store a majority says that the number of the duty is still the newest, and the call carries it. Our own drivers refuse an older number; a driver we did not write cannot be made to."
      ],
      [
        :truth,
        "an older store opens in a newer engenho and a step back is refused by name",
        "The disk says what its log needs of a reader. An engenho that reads less says which one wrote it, touches nothing and waits; it opens again once those entries are purged."
      ],
      [
        :truth,
        "a copy of the store is taken while writes go on",
        "It is read from a view of the disk that no write touches, in pieces, and the file that names them comes last."
      ],
      [
        :truth,
        "a store comes back from its copy outside the system",
        "A machine with no store goes on from the newest whole copy, and gives no number twice; what came after the copy is lost."
      ],
      [
        :truth,
        "a watch goes on after a restart",
        "What was kept stays on the disk for a declared time, in a store of records. A kind with light writes lists again: what was told and never kept is gone."
      ],
      [
        :truth,
        "the first engenho starts with nothing else running",
        "A machine with no network and one daemon serves the API and answers from its first pod, whose closure it carries."
      ],
      [
        :truth,
        "a system is known by an id made from its founding key and a type it declares",
        "The public half of the founding key is declared once in the System named this and cannot be changed; the id is made from it alone. Any word is a type."
      ],
      [
        :truth,
        "where a system ends is declared and never guessed",
        "Its edge says which machines may come in, by their key or by a label of their claim. What is only near is told nothing, and one that is refused is told why."
      ],
      [
        :truth,
        "a system changes its signing key and keeps its id",
        "The founding key signs which key speaks for the system and until when. engenho makes that key and says only its public half."
      ],
      [
        :truth,
        "two systems are neighbours only when both say so",
        "Each names the other by its founding key and answers its questions, signed. The tie lasts as long as the answers come; without them it wears away."
      ],
      [
        :truth,
        "a system tells its neighbour only what its policy lets out",
        "What is told is the whole list of what is offered: marked with `engenho.io/offered`, of a kind that both sides let, and made field by field. Of a service that is its ports. What is let out no longer is gone there at once."
      ],
      [
        :truth,
        "an offer from a neighbour is shown as its own kind and never as ours",
        "It is an `Offer`, named by our name for the neighbour, and says whose it is. When its maker is no longer heard it is old, and when the tie closes it goes. No service of ours follows from it."
      ],
      [
        :truth,
        "a secret never leaves by the bus",
        "No kind that holds secrets can be offered, whatever both sides let and however it is marked, and its name is not told either."
      ],
      [
        :truth,
        "engenho signs and checks news and the bus never holds the key",
        "Each list has a number that only rises and is signed under the key that the founding key granted. One that was changed on the way, signed by another or older than the last is refused, and why is said at the neighbour."
      ],
      [
        :truth,
        "a tie tells how old its proof is and warns before it closes",
        "A late proof is a condition and a number while the tie is still open, with the time it will close."
      ],
      [
        :truth,
        "a hello that does not fit is refused with its reason",
        "The id, the key, the proof and the shapes are looked at first, and the one refused is told why. Policies that share nothing make a tie with nothing in it, and it says so."
      ],
      [
        :truth,
        "what two systems agreed is worked out again with every proof",
        "Each side says what it reads, lets out and lets in, and both find the same terms by one rule. An old word changes nothing, and what is no longer let out ends at once."
      ],
      [
        :truth,
        "a policy may name a type and a type nobody knows gets the default",
        "A system says its type in its hello. What a neighbour may be told is what is declared for it, else for its type, else for every type that is not named."
      ],
      [
        :truth,
        "a system taken out leaves nothing behind in the others",
        "Its hello, its key, its terms and its numbers go with its name. Named again it begins anew, and nothing it said before counts."
      ],
      [
        :truth,
        "a silent neighbour is withdrawn and nothing inside stops",
        "What was agreed with it ends when its tie closes. Writes, pods and the other ties go on, since no vote is ever held between two systems."
      ],
      [
        :truth,
        "what is held is changed only under its newest number",
        "A write for a duty, or for the order of writes, says the number that was given with it, and is refused where writes are put in order once a newer one was given. No clock decides."
      ],
      [
        :judgement,
        "every duty is taken up by any engenho and none is given by name",
        "One that leaves gives its duties back and any other takes them; one that is not heard for a declared time loses them. Who is a member stays with whoever puts the writes in order."
      ],
      [
        :truth,
        "gossip is never an object and never has a version number",
        "What members say of themselves goes from one to another by chance and is kept nowhere; a reader of the API never meets it."
      ],
      [
        :truth,
        "gossip alone takes no hold from anyone",
        "A member that says nothing keeps what it holds for as long as whoever puts the writes in order hears it."
      ],
      [
        :engenho,
        "gossip stops at the edge of its system",
        "Only a member is told a word, and only a member's word is passed on; one that left is spoken of no more."
      ],
      [
        :truth,
        "light writes are on from the first start",
        "Each kept write leaves numbers for 64 light ones, once every member reads them. A whole system that stops at once loses the light ones it was not given time to write down."
      ],
      [
        :truth,
        "two versions serve one system while links are cut",
        "While machines are replaced, each member in turn loses one other and then all of them; every promised write is still there."
      ],
      [
        :truth,
        "a new rule is written only when every member can read it",
        "Members say how much of the history they read; a leader writes no more than the oldest does, and once more is written an older one is given no place."
      ],
      [
        :truth,
        "a reader is told how old its answer is",
        "A read of the newest asks the majority; any other carries its age, and says so in words once it is old."
      ],
      [
        :hands,
        "the etcd door knows who is asking",
        "It shows every object, so only a certificate of this system whose holder may read everything comes through."
      ],
      [
        :truth,
        "a spec edit rebuilds no daemon",
        "The spec is read by people and checks, so it is no input of the binary."
      ],
      [
        :truth,
        "an address is given once whichever member is asked",
        "An object of its own holds each one, made only where none is, so the history says whose it is."
      ],
      [
        :truth,
        "a namespace given a share is refused past it",
        "`ResourceQuota` and `LimitRange`, however many write at once; the counts are corrected as things go."
      ],
      [
        :truth,
        "a webhook may mend an object before it is judged",
        "Those that may change an object are asked first, then its schema is checked, then those that judge."
      ],
      [
        :truth,
        "one busy caller cannot starve the rest",
        "Callers wait in their own lines, by `FlowSchema` and `PriorityLevelConfiguration`; leases go first."
      ],
      [
        :truth,
        "a rule a custom kind declares about its fields is kept",
        "For its status too; what was stored before its rule can still be changed elsewhere."
      ],
      [
        :truth,
        "a webhook is asked only when its conditions hold",
        "A condition that has no answer refuses the request, unless the webhook says it may be done without."
      ],
      [
        :truth,
        "a webhook knows a custom kind by its other versions",
        "An object written in one version is shown in the version the rules name, and what the webhook changes is converted back."
      ],
      [
        :truth,
        "a token dies with the account or pod it names",
        "Every request asks whether both are still there; a node may only log it while it is brought across."
      ],
      [
        :hands,
        "one pod names a build for each kind of machine",
        "`nix:x86_64-linux=<closure>,aarch64-darwin=<closure>`: a node takes its own, and one that has none is passed over."
      ],
      [
        :hands,
        "a missing closure with a broken store is unavailable naming the path",
        "A closure that cannot be had is named, never waited for in silence."
      ],
      [
        :whole,
        "the closure reaches through the runtime and stops at revoada",
        "What ships is known by name, and drafts stay out of it."
      ],
      [
        :makers,
        "the bus hears engenho only through its api",
        "What carries the words of a system to its neighbours is a pod, installed by its chart. Its account may watch neighbours and write what they say, and nothing else; what it writes is believed by its signature alone. Nothing of it is in engenho, which goes on without it."
      ],
      [
        :makers,
        "what a neighbour costs does not grow with how many systems there are",
        "A system listens at one place, hears those it named and holds one word for each of them. Nowhere is there a list of all. Counted in a world of 5 systems and in one of 60, it is the same."
      ],
      [
        :makers,
        "an environment is one object and all of it is found from it",
        "One declaration raises a namespace with its limits and its programs. Each carries the mark of the environment and is owned by it, and what stood there under the same name is not touched. When the one object goes, all of it goes."
      ],
      [
        :makers,
        "what an environment needs next is decided in blue and touches nothing",
        "What was declared and what was seen go in as text, and the next steps come out; the program is loaded with nothing it may reach. The same facts give the same steps through a whole life."
      ],
      [
        :makers,
        "the maker of environments is a pod and engenho runs without it",
        "It is installed as any chart is, and its kind comes with it. When it is taken away engenho starts again, the environment still answers, and deleting the one object still takes all of it along. No environment code is in the daemon."
      ],
      [
        :makers,
        "a maker stopped at any step goes on where it was and makes nothing twice",
        "It is stopped after every write in turn, the answer lost each time. Another goes on, and the states, the things made and the end are the same."
      ],
      [
        :makers,
        "an environment that would pass its most is refused before it starts",
        "Memory, machines and hours are added up from the declaration. One that needs more is told which limit it would pass, and nothing is made. What it costs waits for a place that has a price."
      ],
      [
        :makers,
        "an environment ends at its time though its maker is gone",
        "The time is written on its namespace, and engenho deletes a namespace whose time has passed. `controllers.namespace_ends` turns that off."
      ],
      [
        :makers,
        "a second environment on one host meets nothing of the first",
        "Its pods reach each other and nobody else, and nobody else reaches them. A name of another namespace is not there for them, and with their own account they read nothing of it. The chart's `edge` turns that off, and where no kernel holds the policies the environment says so."
      ],
      [
        :makers,
        "an airgap is off until it is asked for and then closed before anything starts",
        "The declaration alone turns it on, and its namespace then says `engenho.io/airgap: closed`. Its pods get roads to what is in the system and to nothing else, and no policy opens more to them than their own namespace. A node that cannot keep that starts none of them, and nothing is started before a kernel holds the edge."
      ],
      [
        :makers,
        "nothing starts behind an airgap until the closing is proven",
        "One pod tries every road first, and each pod tries them again from where it stands before its own program runs. A road that answers, or refuses, is open: the environment says which, and nothing in it starts. The chart's `airgap.roads` says which roads there are; with none, the environment says that nobody tried."
      ],
      [
        :makers,
        "a try that could not have succeeded proves nothing",
        "A pod inside answers before a road is tried, and where it is not heard nothing starts. Roads that were found shut are tried again by the maker, whom nothing closes: one that is shut there too is named by the environment, or is waited for when the chart's `airgap.unshown` is `wait`."
      ],
      [
        :makers,
        "an airgap is tried from inside and outside for as long as it lives",
        "When the time in the chart's `airgap.againSeconds` has passed, a new pod inside tries the roads again and the maker asks for every pod from outside. What closes the environment is read at each look. An open road, a pod that is reached, or rules that are not the declared ones are told, and what the environment holds goes on."
      ],
      [
        :makers,
        "an environment that was removed left nothing and says what it looked for",
        "It is gone when its mark was found nowhere, twice. It says which kinds it looked for and how many are left, and the whole API is read to check that."
      ]
    ]
  )
end

@doc """
claims: what is true of the code today and stands between engenho and more than one machine. Each is seen as a text that is there or gone, so the day the code changes the check asks for this list to be settled. `ends` names the debt that will end it.

    map((c) -> c[:stands], take(1, claims)) #=> [:gone]
"""
def claims()
  map(
    (c) -> {says: c[0], file: c[1], text: c[2], stands: c[3], ends: c[4]},
    [
      [
        "a node cannot say which cloud machine it is",
        "engenho-runtime/src",
        "providerID",
        :gone,
        "each proof of birth stops what it says it stops"
      ],
      [
        "nothing here asks a cloud for a machine",
        "engenho-runtime/src",
        "NodeClaim",
        :gone,
        "a second try at one claim buys one machine"
      ],
      [
        "the whole state is held in memory",
        "engenho-store/src/state.rs",
        "pub resources: BTreeMap<ResourceKey",
        :there,
        "what is stored may be larger than memory"
      ],
      [
        "the etcd door refuses every write",
        "engenho-etcd/src/server.rs",
        "write_refused(\"Txn\")",
        :there,
        "a kube apiserver we did not write runs on engenho"
      ]
    ]
  )
end

@doc """
chapters: every document, and how far to believe it. `:current` says what the code does, `:plan` what is wanted, `:record` what was measured on a day, `:draft` is fenced off, and `:mixed` states wishes as facts in places; `why` says where. A document speaks for its reasons; this spec speaks for what is so.

    chapters["docs/FABRIC.md"][0] #=> :draft
"""
def chapters()
  {
    "README.md" => [
      :mixed,
      "the front page; its contract table is dated row by row"
    ],
    "CLAUDE.md" => [:current, "how to build, test and change engenho"],
    "M0-ROADMAP.md" => [:record, "the first road to one node, from June"],
    "M0.1-PLAN.md" => [:record, "the first single node, step by step"],
    "docs/API-SURFACE.md" => [:plan, "more faces from one model"],
    "docs/CI-PIPELINE.md" => [:current, "what runs on a push and on a tag"],
    "docs/CNI-CSI-PROGRAMME.md" => [
      :record,
      "both plugin contracts built; attaching a pod is not called"
    ],
    "docs/CONSISTENCY-FABRIC.md" => [
      :plan,
      "a tier for each resource; only the strong one runs"
    ],
    "docs/CONTROL-PLANE.md" => [:current, "managing the daemon itself"],
    "docs/DEVELOPMENT.md" => [
      :current,
      "how a change is made, tried and landed"
    ],
    "docs/DISTRIBUTED.md" => [
      :plan,
      "revoada: roles that move; linked by no shipped binary"
    ],
    "docs/ENGENHO-LOCAL-FAST-BRINGUP.md" => [
      :record,
      "why an early local cluster was slow to start"
    ],
    "docs/EVERY-NODE-ONE-CLUSTER.md" => [
      :plan,
      "one cluster of every node; the mesh and the learner's join are built behind a feature"
    ],
    "docs/FABRIC.md" => [
      :draft,
      "NATS inside one system, decided against; between systems it is packaged, see the spec"
    ],
    "docs/FLEET-DESIGN.md" => [
      :plan,
      "classes of state, leased roles, placement, and the node as a release"
    ],
    "docs/IMPROVEMENT-DELTA.md" => [:record, "what changed against the plan"],
    "docs/IMPROVEMENT-PLAN.md" => [
      :record,
      "defects by class at one commit, and the order to end them"
    ],
    "docs/K9S-CONFORMANCE.md" => [:current, "what k9s asks and what answers"],
    "docs/JOINING.md" => [
      :current,
      "how a machine is let into a system, what it is trusted with, and how it leaves"
    ],
    "docs/LEAN.md" => [:plan, "what engenho owns and what it composes"],
    "docs/LOCAL-BRINGUP.md" => [:current, "one node on this machine"],
    "docs/M0-ROADMAP.md" => [:record, "the kinds, generated"],
    "docs/MANY-FACES.md" => [:plan, "one truth under several APIs"],
    "docs/NATIVE-GITOPS.md" => [
      :current,
      "the Flux kinds served, and which are reconciled"
    ],
    "docs/NETWORK.md" => [
      :current,
      "how a pod reaches another, finds it by name, and what the network must do for it"
    ],
    "docs/PITR-READINESS.md" => [
      :record,
      "what a database restore needs of engenho"
    ],
    "docs/QUALIFICATION.md" => [
      :current,
      "the gaps found by running real manifests"
    ],
    "docs/RECOVERABLE-STATE.md" => [
      :plan,
      "votes, fencing, and what comes back"
    ],
    "docs/RESILIENCE.md" => [
      :plan,
      "formations that survive losses; typed in a crate no daemon links"
    ],
    "docs/SECURITY.md" => [:current, "what a pod gets by saying nothing"],
    "docs/STATE-MACHINES.md" => [:current, "each machine and its source"],
    "docs/STRATEGY.md" => [:plan, "one truth, many faces, attested bits"],
    "docs/TESTING-A-RUNTIME.md" => [
      :current,
      "how a container runtime is proven"
    ],
    "docs/TYPESCAPE.md" => [:current, "the typed universe, by source"],
    "docs/WHY-ENGENHO.md" => [:current, "the case for it"]
  }
end

@doc """
standings: what each standing of a chapter means.

    standings[:draft] #=> "is fenced off"
"""
def standings()
  {
    current: "says what the code does",
    plan: "says what is wanted",
    record: "says what was measured on its day",
    draft: "is fenced off",
    mixed: "states a wish as a fact in places"
  }
end
