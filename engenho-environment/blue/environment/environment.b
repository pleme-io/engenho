@moduledoc """
environment decides what one environment needs next.

What was declared and what was seen go in as JSON text; the next steps come out as data, and Rust does them. No word reads a clock, a network or a file: the time, and everything that was found, are in what was seen. The same facts always give the same steps, so a maker that was stopped asks again and goes on.

    space_of({"metadata" => {"name" => "try"}}) #=> "env-try"
"""

@doc """
field: A record's value at a key, or the default when it is absent or the record is not one.

    field({"a" => 1}, "a", 0) #=> 1
    field(nil, "a", 0) #=> 0
"""
def field(m, key, default)
  if not map?(m)
    default
  elsif get(m, key).nil?
    default
  else
    get(m, key)
  end
end

@doc """
mark: The label on all that is made for an environment. Its value is the environment's uid, so one that was made again under the same name owns nothing of the first.

    mark #=> "engenho.io/environment"
"""
def mark()
  "engenho.io/environment"
end

@doc """
ends: The annotation that says when a thing ends, kept on the thing itself.

    ends #=> "engenho.io/ends"
"""
def ends()
  "engenho.io/ends"
end

def meta_of(environment)
  field(environment, "metadata", {})
end

def spec_of(environment)
  field(environment, "spec", {})
end

@doc """
space_of: The namespace an environment stands in.

    space_of({"metadata" => {"name" => "a"}}) #=> "env-a"
"""
def space_of(environment)
  "env-#{field(meta_of(environment), "name", "")}"
end

@doc """
closures_of: What it holds that starts here.

    closures_of({"spec" => {"contents" => {"closures" => [{"name" => "a"}]}}}) #=> [{"name" => "a"}]
"""
def closures_of(environment)
  field(field(spec_of(environment), "contents", {}), "closures", [])
end

def marks_of(environment)
  {mark => field(meta_of(environment), "uid", "")}
end

def owner_of(environment)
  meta = meta_of(environment)
  {
    "apiVersion" => "engenho.io/v1",
    "kind" => "Environment",
    "name" => field(meta, "name", ""),
    "uid" => field(meta, "uid", ""),
    "controller" => true
  }
end

@doc """
space: The namespace an environment stands in, with its end written on it. One that is closed learns no names but its own.
"""
def space(environment, until, closed)
  {
    "apiVersion" => "v1",
    "kind" => "Namespace",
    "metadata" => {
      "name" => space_of(environment),
      "labels" => marks_of(environment),
      "annotations" => notes(until, closed, airgapped?(environment)),
      "ownerReferences" => [owner_of(environment)]
    }
  }
end

@doc """
names: The annotation by which a namespace keeps its pods to its own names.

    names #=> "engenho.io/names"
"""
def names()
  "engenho.io/names"
end

@doc """
airgap: The annotation by which a namespace has no road out.

    airgap #=> "engenho.io/airgap"
"""
def airgap()
  "engenho.io/airgap"
end

@doc """
airgapped?: Whether an environment asks for an airgap. It does so in its declaration and nowhere else.

    airgapped?({}) #=> false
    airgapped?({"spec" => {"airgap" => true}}) #=> true
"""
def airgapped?(environment)
  field(spec_of(environment), "airgap", false)
end

def notes(until, closed, airgapped)
  if airgapped
    {ends => until, names => "own", airgap => "closed"}
  elsif closed
    {ends => until, names => "own"}
  else
    {ends => until}
  end
end

@doc """
inside: The metadata of a thing in the environment's namespace.
"""
def inside(environment, name)
  labelled(environment, name, marks_of(environment))
end

def labelled(environment, name, labels)
  {
    "name" => name,
    "namespace" => space_of(environment),
    "labels" => labels,
    "ownerReferences" => [owner_of(environment)]
  }
end

@doc """
edge: What keeps an environment to itself: its pods reach each other and who answers names, and nobody else reaches them.

    edge({"metadata" => {"name" => "a"}})["spec"]["policyTypes"] #=> ["Ingress", "Egress"]
"""
def edge(environment)
  own = {"podSelector" => {}}
  resolver = {
    "namespaceSelector" => {
      "matchLabels" => {"kubernetes.io/metadata.name" => "kube-system"}
    },
    "podSelector" => {"matchLabels" => {"k8s-app" => "kube-dns"}}
  }
  {
    "apiVersion" => "networking.k8s.io/v1",
    "kind" => "NetworkPolicy",
    "metadata" => inside(environment, "edge"),
    "spec" => {
      "podSelector" => {},
      "policyTypes" => %w[Ingress Egress],
      "ingress" => [{"from" => [own]}],
      "egress" => [
        {"to" => [own]},
        {
          "to" => [resolver],
          "ports" => [
            {"port" => 53, "protocol" => "UDP"},
            {"port" => 53, "protocol" => "TCP"}
          ]
        }
      ]
    }
  }
end

@doc """
closed?: Whether this environment is closed. It is, unless the maker was told to leave them open, and one with an airgap is closed even then.

    closed?({}) #=> true
    closed?({"edge" => "open"}) #=> false
    closed?({"edge" => "open", "environment" => {"spec" => {"airgap" => true}}}) #=> true
"""
def closed?(facts)
  field(facts, "edge", "closed") == "closed" or
    airgapped?(field(facts, "environment", {}))
end

@doc """
edge_held?: Whether a kernel says that it holds the edge.

    edge_held?({}) #=> false
"""
def edge_held?(facts)
  field(seen(facts, "NetworkPolicy", "edge"), "held", false)
end

@doc """
stands: What is said of an environment that has all it holds. An edge that no kernel holds is said, since it looks like one that is.

    stands({"edge" => "open"}) #=> "all it holds is ready"
    stands({}) #=> "all it holds is ready, and nothing here holds its edge"
"""
def stands(facts)
  if closed?(facts) and not edge_held?(facts)
    "all it holds is ready, and nothing here holds its edge"
  elsif airgapped?(field(facts, "environment", {})) and not tries?(facts)
    "all it holds is ready, and nobody tried its roads"
  elsif length(unshown(facts)) != 0
    "all it holds is ready, and no try of #{join(unshown(facts), ", ")} could have succeeded"
  else
    "all it holds is ready"
  end
end

@doc """
most: The limit of all that stands in an environment. What answers inside it is the maker's own, so its memory is added to what was asked for.

    most({"tries" => {}})["spec"]["hard"]["requests.memory"] #=> "1024Mi"
"""
def most(facts)
  environment = field(facts, "environment", {})
  asked = field(spec_of(environment), "most", {})
  ours = if tries?(facts)
    16
  else
    0
  end
  {
    "apiVersion" => "v1",
    "kind" => "ResourceQuota",
    "metadata" => inside(environment, "most"),
    "spec" => {
      "hard" => {
        "requests.memory" => "#{field(asked, "memoryMiB", limits[0][1]) + ours}Mi"
      }
    }
  }
end

@doc """
roads: What the pod that tries the roads is called, and the first step of every other.

    roads #=> "roads"
"""
def roads()
  "roads"
end

@doc """
answers: What the pod and the service are called that answer inside an environment whose roads are tried.

    answers #=> "answers"
"""
def answers()
  "answers"
end

def door_of(facts)
  field(tries_of(facts), "inside", 8099)
end

def answering()
  {"engenho.io/answers" => "yes"}
end

@doc """
door: The name inside by which what answers is found. Who tries the roads asks it first: where nothing answers, no road proves anything.
"""
def door(facts)
  {
    "apiVersion" => "v1",
    "kind" => "Service",
    "metadata" => inside(field(facts, "environment", {}), answers),
    "spec" => {
      "selector" => answering,
      "ports" => [{"port" => door_of(facts), "targetPort" => door_of(facts)}]
    }
  }
end

@doc """
answerer: The pod that answers inside an environment for as long as it stands.
"""
def answerer(facts)
  environment = field(facts, "environment", {})
  {
    "apiVersion" => "v1",
    "kind" => "Pod",
    "metadata" => labelled(
      environment,
      answers,
      {
        mark => field(meta_of(environment), "uid", ""),
        "engenho.io/answers" => "yes"
      }
    ),
    "spec" => {
      "containers" => [
        {
          "name" => answers,
          "image" => field(tries_of(facts), "image", ""),
          "command" => [
            "engenho-environment",
            "answer",
            "--inside",
            "#{door_of(facts)}"
          ],
          "resources" => {"requests" => {"memory" => "16Mi"}}
        }
      ]
    }
  }
end

def tries_of(facts)
  field(facts, "tries", {})
end

@doc """
tries?: Whether the roads out of this environment are tried: it has an airgap, and somebody said which roads there are.

    tries?({"tries" => {"roads" => ["host=:6443"]}}) #=> false
"""
def tries?(facts)
  airgapped?(field(facts, "environment", {})) and
    length(field(tries_of(facts), "roads", [])) != 0
end

@doc """
trying: The program that tries every road from where it stands, once something inside has answered it, and ends with 0 when all are shut.

    trying({"tries" => {"roads" => ["host=:6443"]}}, "16Mi")["command"] #=> ["engenho-environment", "try", "--within", "3", "--first", "answers:8099", "--road", "host=:6443"]
"""
def trying(facts, memory)
  tries = tries_of(facts)
  {
    "name" => roads,
    "image" => field(tries, "image", ""),
    "command" => flatten(
      [
        [
          "engenho-environment",
          "try",
          "--within",
          "#{field(tries, "within", 3)}",
          "--first",
          "#{answers}:#{door_of(facts)}"
        ],
        map((road) -> ["--road", road], field(tries, "roads", []))
      ]
    ),
    "env" => [
      {
        "name" => "HOST_IP",
        "valueFrom" => {"fieldRef" => {"fieldPath" => "status.hostIP"}}
      }
    ],
    "resources" => {"requests" => {"memory" => memory}}
  }
end

@doc """
trier: The pod that tries the roads before anything else is started. It runs once, so what it found stays to be read.
"""
def trier(facts)
  {
    "apiVersion" => "v1",
    "kind" => "Pod",
    "metadata" => inside(field(facts, "environment", {}), roads),
    "spec" => {
      "restartPolicy" => "Never",
      "containers" => [trying(facts, "16Mi")]
    }
  }
end

@doc """
started: The pod of one closure. Where the roads are tried, its program waits until they were tried from where it stands.
"""
def started(facts, closure)
  before = if tries?(facts)
    [trying(facts, "#{field(closure, "memoryMiB", 128)}Mi")]
  else
    []
  end
  pod(field(facts, "environment", {}), closure, before)
end

def pod(environment, closure, before)
  {
    "apiVersion" => "v1",
    "kind" => "Pod",
    "metadata" => inside(environment, field(closure, "name", "")),
    "spec" => {
      "initContainers" => before,
      "containers" => [
        {
          "name" => field(closure, "name", ""),
          "image" => "nix:#{field(closure, "path", "")}",
          "args" => field(closure, "args", []),
          "resources" => {
            "requests" => {"memory" => "#{field(closure, "memoryMiB", 128)}Mi"}
          }
        }
      ]
    }
  }
end

@doc """
unmet: What was asked for that this maker can not give, or nil. It is said before anything is made: a part that was passed over in silence would be believed.

    unmet({"spec" => {"place" => "namespace"}}) #=> nil
    unmet({"spec" => {"place" => "cloud"}}) #=> "this maker has no hands for a cloud yet"
    unmet({"spec" => {"airgap" => true}}) #=> nil
"""
def unmet(environment)
  spec = spec_of(environment)
  contents = field(spec, "contents", {})
  place = field(spec, "place", "namespace")
  if place != "namespace"
    "this maker has no hands for a #{place} yet"
  elsif length(field(spec, "egress", [])) != 0
    "this maker can not hold an environment to what it may reach yet"
  elsif field(spec, "seed", "nothing") != "nothing"
    "this maker can not begin with #{field(spec, "seed", "")} data yet"
  elsif length(field(contents, "charts", [])) != 0
    "this maker can not start charts yet"
  elsif field(contents, "engenho", false)
    "a system of its own needs a machine, not a namespace"
  end
end

@doc """
needs: What an environment uses, added up from its declaration alone: memory for all it starts, machines of its own, and the hours it may stand. One in a namespace has no machine of its own.

    needs({"spec" => {"ends" => "90m"}})["hours"] #=> 2
"""
def needs(environment)
  spec = spec_of(environment)
  own = if field(spec, "place", "namespace") == "namespace"
    0
  else
    1
  end
  {
    "memoryMiB" => reduce(
      (a, b) -> a + b,
      0,
      map(
        (closure) -> field(closure, "memoryMiB", 128),
        closures_of(environment)
      )
    ),
    "machines" => own,
    "hours" => hours_of(field(spec, "ends", "2h"))
  }
end

@doc """
hours_of: A length of time in whole hours, and a part of one is one.

    hours_of("61m") #=> 2
    hours_of("2h") #=> 2
    hours_of("3d") #=> 72
"""
def hours_of(lasts)
  if ends_with?(lasts, "d")
    24 * counted(lasts, "d")
  elsif ends_with?(lasts, "h")
    counted(lasts, "h")
  else
    floor((counted(lasts, "m") + 59) / 60)
  end
end

def counted(lasts, unit)
  json_read(split(lasts, unit)[0])
end

@doc """
passes: Which limit the declaration would pass, or nil. A limit that is not said is the one the kind gives.

    passes({"spec" => {"ends" => "2h", "most" => {"hours" => 1}}}) #=> "it needs 2 hours, and its most is 1"
    passes({"spec" => {"ends" => "2h"}}) #=> nil
"""
def passes(environment)
  needed = needs(environment)
  most = field(spec_of(environment), "most", {})
  over_it = filter(
    (limit) -> get(needed, limit[0]) > field(most, limit[0], limit[1]),
    limits
  )
  if length(over_it) != 0
    named = over_it[0][0]
    "it needs #{get(needed, named)} #{named}, and its most is #{field(most, named, over_it[0][1])}"
  end
end

@doc """
limits: What an environment may use when nothing is said.

    limits[0] #=> ["memoryMiB", 1024]
"""
def limits()
  [["memoryMiB", 1024], ["machines", 1], ["hours", 24]]
end

@doc """
seen: The first thing found of a kind and a name, or nil.

    seen({"found" => [{"kind" => "Pod", "name" => "a"}]}, "Pod", "a") #=> {"kind" => "Pod", "name" => "a"}
    seen({}, "Pod", "a") #=> nil
"""
def seen(facts, kind, name)
  fits = filter(
    fn(thing)
      field(thing, "kind", "") == kind and field(thing, "name", "") == name
    end,
    field(facts, "found", [])
  )
  if length(fits) == 0
    nil
  else
    fits[0]
  end
end

def answer(state, step, hands)
  {"state" => state, "step" => step, "hands" => hands}
end

def make(object)
  {"does" => "make", "object" => object}
end

@doc """
remove: The hand that ends one thing that was found.

    remove({"kind" => "Pod", "name" => "a"})["does"] #=> "remove"
"""
def remove(thing)
  {
    "does" => "remove",
    "kind" => field(thing, "kind", ""),
    "namespace" => field(thing, "namespace", nil),
    "name" => field(thing, "name", "")
  }
end

def staying(things)
  filter((thing) -> not field(thing, "going", false), things)
end

@doc """
removing: End what was found. What stands in a namespace goes with it, so the namespace goes first and the rest is asked for only when it outlives one. It is gone when nothing was found twice.

    removing({"state" => "removing", "found" => []}, "its time is up")["state"] #=> "gone"
    removing({"state" => "ready", "found" => []}, "its time is up")["state"] #=> "removing"
"""
def removing(facts, why)
  found = field(facts, "found", [])
  spaces = filter((thing) -> field(thing, "kind", "") == "Namespace", found)
  if length(found) == 0
    if member?(field(facts, "state", "wanted"), %w[removing gone])
      answer("gone", why, [])
    else
      answer("removing", why, [])
    end
  elsif length(spaces) != 0
    answer("removing", why, map(remove, staying(spaces)))
  else
    answer("removing", why, map(remove, staying(found)))
  end
end

@doc """
late: Why a state took too long, or nil. The limits are the ones the spec gives each state.

    late({"state" => "making", "for" => 1801}) #=> "making took longer than 1800s"
    late({"state" => "ready", "for" => 9000}) #=> nil
"""
def late(facts)
  limits = {"wanted" => 60, "making" => 1800, "proving" => 1800}
  state = field(facts, "state", "wanted")
  limit = field(limits, state, nil)
  if limit != nil
    if field(facts, "for", 0) > limit
      "#{state} took longer than #{limit}s"
    end
  end
end

@doc """
untryable: Why the roads that must be tried can not be, or nil.

    untryable({}) #=> nil
"""
def untryable(facts)
  names = map(
    (closure) -> field(closure, "name", ""),
    closures_of(field(facts, "environment", {}))
  )
  if tries?(facts)
    if field(tries_of(facts), "image", "") == ""
      "this maker was not told its own image, so it can not try a road"
    elsif member?(roads, names)
      "behind an airgap the name #{roads} is taken"
    elsif member?(answers, names)
      "behind an airgap the name #{answers} is taken"
    end
  end
end

@doc """
over: Why it ends now, or nil. An environment that began to end never starts again.

    over({"now" => 5, "until" => 5}) #=> "its time is up"
    over({"now" => 4, "until" => 5}) #=> nil
"""
def over(facts)
  environment = field(facts, "environment", {})
  if member?(field(facts, "state", "wanted"), %w[removing gone])
    field(facts, "step", "it is ending")
  elsif field(meta_of(environment), "deletionTimestamp", nil) != nil
    "it was asked to go"
  elsif field(facts, "now", 0) >= field(facts, "until", 0)
    "its time is up"
  elsif unmet(environment) != nil
    unmet(environment)
  elsif untryable(facts) != nil
    untryable(facts)
  elsif passes(environment) != nil
    passes(environment)
  else
    late(facts)
  end
end

def kept(stood, otherwise)
  if stood
    "ready"
  else
    otherwise
  end
end

@doc """
outside: What the maker found when it tried the same roads from where they were left open, or nil when it did not try yet.

    outside({}) #=> nil
"""
def outside(facts)
  status = field(field(facts, "environment", {}), "status", {})
  field(field(status, "airgap", {}), "tried", nil)
end

@doc """
unshown: The roads that were shut even where they were left open. That such a road is shut inside says nothing.

    unshown({"environment" => {"status" => {"airgap" => {"tried" => [{"road" => "world=1.1.1.1:443", "outside" => "shut"}]}}}}) #=> ["world=1.1.1.1:443"]
    unshown({}) #=> []
"""
def unshown(facts)
  tried = outside(facts)
  if tried.nil?
    []
  else
    map(
      (road) -> field(road, "road", ""),
      filter((road) -> field(road, "outside", "shut") != "open", tried)
    )
  end
end

@doc """
inward: Every pod inside that has an address, as it is asked for from outside. Nobody has to listen at the port, since a refusal is an answer too.

    inward({"found" => [{"kind" => "Pod", "name" => "a", "address" => "10.0.0.7"}]}) #=> [{"name" => "a", "at" => "10.0.0.7:8099"}]
"""
def inward(facts)
  pods = filter(
    fn(thing)
      field(thing, "kind", "") == "Pod" and
        field(thing, "address", nil) != nil and
        field(thing, "exit", nil).nil? and
        not field(thing, "going", false)
    end,
    field(facts, "found", [])
  )
  map(
    fn(pod)
      {
        "name" => field(pod, "name", ""),
        "at" => "#{field(pod, "address", "")}:#{door_of(facts)}"
      }
    end,
    pods
  )
end

def try_outside(facts, found)
  {
    "does" => "try",
    "roads" => field(found, "roads", []),
    "host" => field(found, "host", nil),
    "inward" => inward(facts),
    "ended" => field(found, "ended", nil)
  }
end

@doc """
unlike: What closes this environment and is not as it was declared, in words, or nil.

    unlike({"edge" => "open"}) #=> nil
"""
def unlike(facts)
  environment = field(facts, "environment", {})
  place = seen(facts, "Namespace", space_of(environment))
  rules = field(seen(facts, "NetworkPolicy", "edge"), "closes", nil)
  if not airgapped?(environment)
    nil
  elsif field(place, "closes", nil) != "closed"
    "its namespace no longer says that it is airgapped"
  elsif rules != edge(environment)["spec"]
    "the rules of its edge are not the declared ones"
  end
end

def proven_once?(facts)
  waited = length(unshown(facts)) != 0 and
    field(tries_of(facts), "unshown", "tell") == "wait" and
    field(facts, "state", "wanted") != "ready"
  tries?(facts) and field(facts, "counted", nil) != nil and not waited
end

@doc """
broken: What was found since the roads were proven shut that says they are not, or nil.
"""
def broken(facts)
  status = field(field(facts, "environment", {}), "status", {})
  reached = field(field(status, "airgap", {}), "reached", [])
  open = field(seen(facts, "Pod", roads), "open", [])
  if unlike(facts) != nil
    unlike(facts)
  elsif length(open) != 0
    "a road is open: #{join(open, ", ")}"
  elsif length(reached) != 0
    "it is reached from outside: #{join(reached, ", ")}"
  end
end

@doc """
again: What the hands do so that roads that were proven shut are tried once more when it is time, from inside and then from outside. The environment stays as it is meanwhile.

    again({}) #=> []
"""
def again(facts)
  found = seen(facts, "Pod", roads)
  ended = field(found, "ended", nil)
  counted = field(facts, "counted", 0)
  every = field(tries_of(facts), "again", 300)
  if not proven_once?(facts) or every == 0
    []
  elsif unanswered(facts, "ready") != nil
    unanswered(facts, "ready")["hands"]
  elsif found.nil?
    [make(trier(facts))]
  elsif field(found, "exit", nil).nil?
    []
  elsif field(found, "exit", 0) == 0 and ended != nil and ended > counted
    [try_outside(facts, found)]
  elsif ended.nil? or field(facts, "now", 0) >= ended + every
    map(remove, staying([found]))
  else
    []
  end
end

@doc """
unanswered: What is done until something inside answers, or nil when it does.
"""
def unanswered(facts, waits)
  parts = [["Service", door(facts)], ["Pod", answerer(facts)]]
  absent = filter((part) -> seen(facts, part[0], answers).nil?, parts)
  if length(absent) != 0
    answer(
      waits,
      "something that answers is put inside it",
      map((part) -> make(part[1]), absent)
    )
  elsif not field(seen(facts, "Pod", answers), "ready", false)
    answer(waits, "it waits until something inside it answers", [])
  end
end

@doc """
unproven: What is done while the roads are not proven shut, or nil when they are. Something inside must answer first, and each road is tried once more from where it was left open, since a try that could not have succeeded proves nothing. A try that said nothing is made again; one that found a road open is told.
"""
def unproven(facts, waits)
  found = seen(facts, "Pod", roads)
  exit = field(found, "exit", nil)
  open = field(found, "open", [])
  if not tries?(facts)
    nil
  elsif unanswered(facts, waits) != nil
    unanswered(facts, waits)
  elsif exit == 0 and outside(facts).nil?
    answer(
      waits,
      "its roads are tried from where they are open",
      [try_outside(facts, found)]
    )
  elsif exit == 0 and
      length(unshown(facts)) != 0 and
      field(tries_of(facts), "unshown", "tell") == "wait"
    answer(
      waits,
      "no try of #{join(unshown(facts), ", ")} could have succeeded",
      [try_outside(facts, found)]
    )
  elsif exit == 0
    nil
  elsif found.nil?
    answer(waits, "its roads are tried", [make(trier(facts))])
  elsif length(open) != 0
    answer(waits, "a road is open: #{join(open, ", ")}", [])
  elsif exit.nil?
    answer(waits, "it waits until its roads were tried", [])
  elsif field(found, "silent", false)
    answer(
      waits,
      "nothing inside it answered, so its roads were not tried",
      map(remove, staying([found]))
    )
  else
    answer(waits, "its roads could not be tried", map(remove, staying([found])))
  end
end

@doc """
raising: The first thing that is not there yet, in order: the place, its edge, its limits, what it holds. Behind an airgap nothing is started until a kernel holds the edge and every road was tried and found shut. One that was ready stays ready while a part of it starts again.
"""
def raising(facts)
  environment = field(facts, "environment", {})
  stood = field(facts, "state", "wanted") == "ready"
  waits = kept(stood, "proving")
  place = seen(facts, "Namespace", space_of(environment))
  absent = filter(
    (closure) -> seen(facts, "Pod", field(closure, "name", "")).nil?,
    closures_of(environment)
  )
  waited = filter(
    fn(closure)
      not field(seen(facts, "Pod", field(closure, "name", "")), "ready", false)
    end,
    closures_of(environment)
  )
  if place.nil? and stood
    removing(facts, "its namespace was taken away")
  elsif place.nil?
    answer(
      "making",
      "its namespace is made",
      [make(space(environment, field(facts, "until_text", ""), closed?(facts)))]
    )
  elsif field(place, "going", false)
    removing(facts, "its namespace was taken away")
  elsif closed?(facts) and seen(facts, "NetworkPolicy", "edge").nil?
    answer(
      kept(stood, "making"),
      "its edge is closed",
      [make(edge(environment))]
    )
  elsif seen(facts, "ResourceQuota", "most").nil?
    answer(
      kept(stood, "making"),
      "its limits are put in place",
      [make(most(facts))]
    )
  elsif airgapped?(environment) and not edge_held?(facts)
    answer(kept(stood, "making"), "it waits until a kernel holds its edge", [])
  elsif not proven_once?(facts) and unproven(facts, waits) != nil
    unproven(facts, waits)
  elsif proven_once?(facts) and broken(facts) != nil
    answer(waits, broken(facts), again(facts))
  elsif length(absent) != 0
    answer(
      waits,
      "what it holds is started",
      map((closure) -> make(started(facts, closure)), absent)
    )
  elsif length(waited) != 0
    names = map((closure) -> field(closure, "name", ""), waited)
    answer(waits, "it waits for #{join(names, ", ")}", [])
  else
    answer("ready", stands(facts), again(facts))
  end
end

@doc """
next: What one environment needs now: its state, the one thing it waits for, and what the hands do. The first rule that fits wins.
"""
def next(facts)
  why = over(facts)
  if why.nil?
    raising(facts)
  else
    removing(facts, why)
  end
end

@doc """
decide: The same as `next`, from text to text.

    json_read(decide(json_stringify({"now" => 1, "until" => 1}))).state #=> "removing"
"""
def decide(text)
  json_stringify(next(json_read(text)))
end

def text(says)
  {"type" => "string", "description" => says}
end

def named(says)
  {
    "type" => "string",
    "maxLength" => 59,
    "pattern" => "^[a-z0-9]([-a-z0-9]*[a-z0-9])?$",
    "description" => says
  }
end

def one_of(values, starts_as, says)
  {
    "type" => "string",
    "enum" => values,
    "default" => starts_as,
    "description" => says
  }
end

def list_of(item, most, says)
  {
    "type" => "array",
    "maxItems" => most,
    "description" => says,
    "items" => item
  }
end

def record_of(required, parts)
  {"type" => "object", "required" => required, "properties" => parts}
end

def closure_schema()
  record_of(
    %w[name path],
    {
      "name" => named("What it is called inside the environment."),
      "path" => {
        "type" => "string",
        "maxLength" => 1024,
        "pattern" => "^/nix/store/.+$",
        "description" => "The program, by its store path."
      },
      "args" => list_of({"type" => "string"}, 64, "What it is started with."),
      "memoryMiB" => {"type" => "integer", "minimum" => 1, "default" => 128}
    }
  )
end

def most_of(says)
  {"type" => "integer", "minimum" => 0, "description" => says}
end

@doc """
asked: All a person may write. What is left out is filled in by the server, so the shortest declaration is a name and what it holds.

    asked["required"] #=> ["contents"]
"""
def asked()
  record_of(
    ["contents"],
    {
      "place" => one_of(
        %w[namespace machine cloud],
        "namespace",
        "Where it stands."
      ),
      "contents" => {
        "type" => "object",
        "minProperties" => 1,
        "description" => "What is in it.",
        "properties" => {
          "closures" => list_of(
            closure_schema,
            64,
            "Programs that are started."
          ),
          "charts" => list_of(text("A chart, by reference."), 64, "Charts."),
          "engenho" => {
            "type" => "boolean",
            "description" => "A whole engenho system with nothing in it."
          }
        }
      },
      "seed" => one_of(
        %w[nothing made copied],
        "nothing",
        "What it begins with."
      ),
      "ends" => {
        "type" => "string",
        "pattern" => "^[1-9][0-9]{0,3}[mhd]$",
        "default" => "2h",
        "description" => "How long after it was asked for it is taken down, whatever happens."
      },
      "most" => {
        "type" => "object",
        "default" => {},
        "description" => "How much it may use. A declaration that adds up to more is refused before anything is made.",
        "properties" => {
          "memoryMiB" => most_of("For all it starts, together."),
          "machines" => most_of("Machines of its own."),
          "hours" => most_of("How long it may stand.")
        }
      },
      "egress" => list_of(
        text("A name or an address outside."),
        64,
        "What outside it may call. Nothing, unless it is said."
      ),
      "airgap" => {
        "type" => "boolean",
        "default" => false,
        "description" => "Whether it has no road out at all, whatever a policy in it allows. A node that can not keep that starts nothing of it, and nothing starts before every road out was tried and found shut."
      },
      "whenDisturbed" => one_of(
        %w[tell stop remove],
        "tell",
        "What follows when the airgap was disturbed."
      )
    }
  )
end

def shown()
  record_of(
    [],
    {
      "state" => text("Where in its life it is."),
      "since" => text("Since when."),
      "step" => text("The one thing it waits for, or why it ended."),
      "trouble" => text("What the last hand could not do, or absent."),
      "until" => text("When it ends."),
      "airgap" => record_of(
        [],
        {
          "tried" => list_of(
            record_of(
              %w[road outside],
              {
                "road" => text("The road."),
                "outside" => text("Whether it was open or shut where nothing closes it. One that was shut there too proves nothing.")
              }
            ),
            64,
            "The roads that were found shut inside, and then tried from outside."
          ),
          "reached" => list_of(
            text("A pod."),
            64,
            "What is inside and answered somebody outside."
          ),
          "at" => text("When they were last tried.")
        }
      ),
      "made" => list_of(
        record_of(
          %w[kind name],
          {
            "kind" => text("What it is."),
            "namespace" => text("Where it is."),
            "name" => text("What it is called.")
          }
        ),
        256,
        "What was found of it, by its mark."
      ),
      "looked" => record_of(
        %w[mark kinds left],
        {
          "mark" => text("The label it looked for, with its value."),
          "kinds" => list_of(
            text("A kind."),
            64,
            "Where it looked: every kind it can make, in every namespace."
          ),
          "left" => {"type" => "integer", "description" => "How many it found."}
        }
      )
    }
  )
end

def column(name, path)
  {"name" => name, "type" => "string", "jsonPath" => path}
end

@doc """
kind: The kind Environment, as a definition any Kubernetes takes. The maker brings it; engenho does not know it.
"""
def kind()
  {
    "apiVersion" => "apiextensions.k8s.io/v1",
    "kind" => "CustomResourceDefinition",
    "metadata" => {"name" => "environments.engenho.io"},
    "spec" => {
      "group" => "engenho.io",
      "scope" => "Cluster",
      "names" => {
        "kind" => "Environment",
        "listKind" => "EnvironmentList",
        "plural" => "environments",
        "singular" => "environment",
        "shortNames" => ["env"]
      },
      "versions" => [
        {
          "name" => "v1",
          "served" => true,
          "storage" => true,
          "subresources" => {"status" => {}},
          "additionalPrinterColumns" => [
            column("Place", ".spec.place"),
            column("State", ".status.state"),
            column("Until", ".status.until"),
            column("Step", ".status.step")
          ],
          "schema" => {
            "openAPIV3Schema" => {
              "type" => "object",
              "required" => ["spec"],
              "properties" => {
                "metadata" => {"type" => "object"},
                "spec" => asked,
                "status" => shown
              },
              "x-kubernetes-validations" => [
                {
                  "rule" => "size(self.metadata.name) <= 59",
                  "message" => "a name has at most 59 letters, since its namespace is called env- and the name"
                },
                {
                  "rule" => "self.spec == oldSelf.spec",
                  "message" => "an environment is not changed; make another"
                }
              ]
            }
          }
        }
      ]
    }
  }
end

def definition(_facts)
  json_stringify(kind)
end

test "the shortest declaration needs only what it holds"
  assert asked["required"] == ["contents"]
end

test "nothing is made for an environment that asks for what is not built"
  facts = {
    "environment" => {"spec" => {"place" => "machine"}},
    "now" => 1,
    "until" => 9
  }
  assert next(facts) ==
    answer("removing", "this maker has no hands for a machine yet", [])
end

test "an environment that began to end never starts again"
  facts = {
    "state" => "gone",
    "step" => "its time is up",
    "now" => 1,
    "until" => 9
  }
  assert next(facts) == answer("gone", "its time is up", [])
end
