@moduledoc """
pod_security judges a pod by the Pod Security Standards its namespace names: what breaks the level it enforces, and what it is warned about.

The labels, the levels, the versions and the words are upstream's (k8s.io/pod-security-admission v0.34.3), so a pod is told here what it would be told there. A namespace that says nothing holds nobody. Rust hands the facts as JSON text and applies the verdict; no word reaches the host.

    newest #=> 34
"""

use("jisho", [:keys])
use("junjo", [:sort])
use("retsu", [:flat_map])

@doc """
newest: The newest minor version whose rules are known. A namespace that names a later one is held to this one, as `latest` is.

    newest #=> 34
"""
def newest()
  34
end

@doc """
label: The namespace label of a mode, or of its version.

    label("enforce") #=> "pod-security.kubernetes.io/enforce"
"""
def label(mode)
  "pod-security.kubernetes.io/#{mode}"
end

@doc """
levels: The levels, from the one that holds nothing to the one that holds most.

    levels #=> ["privileged", "baseline", "restricted"]
"""
def levels()
  %w[privileged baseline restricted]
end

@doc """
rank: How much a level holds.

    rank("restricted") > rank("baseline") #=> true
"""
def rank(level)
  if level == "restricted"
    2
  elsif level == "baseline"
    1
  else
    0
  end
end

@doc """
at: What lies under a path of keys, or nil where any of them is absent.

    at({"a" => {"b" => 1}}, ["a", "b"]) #=> 1
    at({"a" => nil}, ["a", "b"]) #=> nil
"""
def at(value, path)
  reduce(
    fn(here, key)
      if map?(here)
        get(here, key)
      end
    end,
    value,
    path
  )
end

@doc """
rows: The list under a key, or an empty one.

    rows({}, "volumes") #=> []
"""
def rows(value, key)
  found = at(value, [key])
  if found.nil?
    []
  else
    found
  end
end

@doc """
quoted: Names, each in quotation marks.

    quoted(["a", "b"]) #=> "\"a\", \"b\""
"""
def quoted(names)
  join(map((name) -> "\"#{name}\"", names), ", ")
end

@doc """
one_of: Every name once, in order.

    one_of(["b", "a", "b"]) #=> ["a", "b"]
"""
def one_of(names)
  sort(
    reduce(
      fn(kept, name)
        if member?(name, kept)
          kept
        else
          append(kept, [name])
        end
      end,
      [],
      names
    )
  )
end

@doc """
several: A word for one or for more.

    several("container", ["a"]) #=> "container"
    several("container", ["a", "b"]) #=> "containers"
"""
def several(word, names)
  if length(names) == 1
    word
  else
    "#{word}s"
  end
end

@doc """
use_word: How one or more of them use something.

    use_word(["a"]) #=> "uses"
"""
def use_word(names)
  if length(names) == 1
    "uses"
  else
    "use"
  end
end

@doc """
containers: Every container of a pod, those that start first among them.

    map((c) -> c["name"], containers({"containers" => [{"name" => "b"}], "initContainers" => [{"name" => "a"}]})) #=> ["a", "b"]
"""
def containers(spec)
  append(
    rows(spec, "initContainers"),
    rows(spec, "containers"),
    rows(spec, "ephemeralContainers")
  )
end

@doc """
names_where: The names of the containers of which something is so.

    names_where({"containers" => [{"name" => "a"}]}, (_c) -> true) #=> ["a"]
"""
def names_where(spec, so)
  map((c) -> c["name"], filter(so, containers(spec)))
end

@doc """
security: A setting of a container's or a pod's security context.

    security({"securityContext" => {"privileged" => true}}, ["privileged"]) #=> true
    security({}, ["privileged"]) #=> nil
"""
def security(of, path)
  at(of, append(["securityContext"], path))
end

@doc """
who: Whoever sets something that may not be set: the pod, the containers, or both.

    who(true, ["a"]) #=> ["pod", "container \"a\""]
    who(false, []) #=> []
"""
def who(pod, names)
  append(
    if pod
      ["pod"]
    else
      []
    end,
    if length(names) == 0
      []
    else
      ["#{several("container", names)} #{quoted(names)}"]
    end
  )
end

@doc """
broken: One broken rule: its short name, and what to change.

    broken("privileged", "x")["reason"] #=> "privileged"
"""
def broken(reason, detail)
  {"reason" => reason, "detail" => detail}
end

@doc """
windows?: Whether a pod says it runs on Windows, which knows none of a few settings.

    windows?({"os" => {"name" => "windows"}}) #=> true
"""
def windows?(spec)
  at(spec, %w[os name]) == "windows"
end

@doc """
own_values: The values containers and the pod give one setting, with the pod's first.

    own_values({"securityContext" => {"x" => 1}, "containers" => [{"securityContext" => {"x" => 2}}]}, ["x"]) #=> [1, 2]
"""
def own_values(spec, path)
  filter(
    (v) -> not v.nil?,
    append(
      [security(spec, path)],
      map((c) -> security(c, path), containers(spec))
    )
  )
end

def privileged(pod, _minor)
  bad = names_where(pod.spec, (c) -> security(c, ["privileged"]) == true)
  if length(bad) != 0
    broken(
      "privileged",
      "#{several("container", bad)} #{quoted(bad)} must not set securityContext.privileged=true"
    )
  end
end

def host_namespaces(pod, _minor)
  bad = filter(
    (key) -> at(pod.spec, [key]) == true,
    %w[hostNetwork hostPID hostIPC]
  )
  if length(bad) != 0
    broken("host namespaces", join(map((key) -> "#{key}=true", bad), ", "))
  end
end

def host_process(pod, _minor)
  path = %w[windowsOptions hostProcess]
  bad = who(
    security(pod.spec, path) == true,
    names_where(pod.spec, (c) -> security(c, path) == true)
  )
  if length(bad) != 0
    broken(
      "hostProcess",
      "#{join(bad, " and ")} must not set securityContext.windowsOptions.hostProcess=true"
    )
  end
end

def added(container)
  found = security(container, %w[capabilities add])
  if found.nil?
    []
  else
    found
  end
end

@doc """
usual_capabilities: The capabilities a container may add under `baseline`.

    member?("NET_ADMIN", usual_capabilities) #=> false
"""
def usual_capabilities()
  %w[
    AUDIT_WRITE
    CHOWN
    DAC_OVERRIDE
    FOWNER
    FSETID
    KILL
    MKNOD
    NET_BIND_SERVICE
    SETFCAP
    SETGID
    SETPCAP
    SETUID
    SYS_CHROOT
  ]
end

def too_many(spec, allowed)
  strange = (c) -> filter((cap) -> not member?(cap, allowed), added(c))
  bad = names_where(spec, (c) -> length(strange(c)) != 0)
  if length(bad) != 0
    all = one_of(flat_map(containers(spec), strange))
    "#{several("container", bad)} #{quoted(bad)} must not include #{quoted(all)} in securityContext.capabilities.add"
  end
end

def capabilities_baseline(pod, _minor)
  said = too_many(pod.spec, usual_capabilities)
  if said != nil
    broken("non-default capabilities", said)
  end
end

def capabilities_restricted(pod, minor)
  if not (minor >= 25 and windows?(pod.spec))
    keeps = names_where(
      pod.spec,
      fn(c)
        dropped = security(c, %w[capabilities drop])
        dropped.nil? or not member?("ALL", dropped)
      end
    )
    missing = if length(keeps) != 0
      "#{several("container", keeps)} #{quoted(keeps)} must set securityContext.capabilities.drop=[\"ALL\"]"
    end
    said = filter(
      (s) -> not s.nil?,
      [missing, too_many(pod.spec, ["NET_BIND_SERVICE"])]
    )
    if length(said) != 0
      broken("unrestricted capabilities", join(said, "; "))
    end
  end
end

def host_path(pod, _minor)
  bad = map(
    (v) -> v["name"],
    filter((v) -> not at(v, ["hostPath"]).nil?, rows(pod.spec, "volumes"))
  )
  if length(bad) != 0
    broken("hostPath volumes", "#{several("volume", bad)} #{quoted(bad)}")
  end
end

@doc """
allowed_volumes: The kinds of volume a pod may have under `restricted`.

    member?("hostPath", allowed_volumes) #=> false
"""
def allowed_volumes()
  %w[
    configMap
    csi
    downwardAPI
    emptyDir
    ephemeral
    image
    persistentVolumeClaim
    projected
    secret
  ]
end

@doc """
refused_volumes: The kinds `restricted` refuses by name.

    member?("nfs", refused_volumes) #=> true
"""
def refused_volumes()
  %w[
    hostPath
    gcePersistentDisk
    awsElasticBlockStore
    gitRepo
    nfs
    iscsi
    glusterfs
    rbd
    flexVolume
    cinder
    cephfs
    flocker
    fc
    azureFile
    vsphereVolume
    quobyte
    azureDisk
    photonPersistentDisk
    portworxVolume
    scaleIO
    storageos
  ]
end

@doc """
volume_kind: The kind of a volume that is refused, or nil for one that is not.

    volume_kind({"name" => "a", "nfs" => {}}) #=> "nfs"
    volume_kind({"name" => "a", "emptyDir" => {}}) #=> nil
    volume_kind({"name" => "a"}) #=> "unknown"
"""
def volume_kind(volume)
  is = (kind) -> not at(volume, [kind]).nil?
  if not any?(is, allowed_volumes)
    append(filter(is, refused_volumes), ["unknown"])[0]
  end
end

def restricted_volumes(pod, _minor)
  bad = filter((v) -> volume_kind(v) != nil, rows(pod.spec, "volumes"))
  if length(bad) != 0
    names = map((v) -> v["name"], bad)
    kinds = one_of(map(volume_kind, bad))
    broken(
      "restricted volume types",
      "#{several("volume", names)} #{quoted(names)} #{use_word(names)} #{several("restricted volume type", kinds)} #{quoted(kinds)}"
    )
  end
end

def host_ports(pod, _minor)
  taken = fn(c)
    filter(
      (p) -> not p.nil? and p != 0,
      map((p) -> at(p, ["hostPort"]), rows(c, "ports"))
    )
  end
  bad = names_where(pod.spec, (c) -> length(taken(c)) != 0)
  if length(bad) != 0
    ports = one_of(map(to_s, flat_map(containers(pod.spec), taken)))
    broken(
      "hostPort",
      "#{several("container", bad)} #{quoted(bad)} #{use_word(bad)} #{several("hostPort", ports)} #{join(ports, ", ")}"
    )
  end
end

@doc """
probe_hosts: The hosts a container's probes and lifecycle hooks name.

    probe_hosts({"livenessProbe" => {"httpGet" => {"host" => "h"}}}) #=> ["h"]
"""
def probe_hosts(container)
  handlers = append(
    map(
      (p) -> at(container, [p]),
      %w[livenessProbe readinessProbe startupProbe]
    ),
    map((h) -> at(container, ["lifecycle", h]), %w[postStart preStop])
  )
  filter(
    (h) -> not h.nil? and h != "",
    flat_map(
      handlers,
      (h) -> [at(h, %w[httpGet host]), at(h, %w[tcpSocket host])]
    )
  )
end

def host_probes(pod, _minor)
  bad = one_of(names_where(pod.spec, (c) -> length(probe_hosts(c)) != 0))
  if length(bad) != 0
    hosts = one_of(flat_map(containers(pod.spec), probe_hosts))
    broken(
      "probe or lifecycle host",
      "#{several("container", bad)} #{quoted(bad)} #{use_word(bad)} #{several("probe or lifecycle host", hosts)} #{quoted(hosts)}"
    )
  end
end

def app_armor(pod, _minor)
  path = %w[appArmorProfile type]
  bad? = fn(t)
    not t.nil? and not member?(t, ["RuntimeDefault", "Localhost", ""])
  end
  notes = rows(pod, "annotations")
  marked = sort(
    map(
      (key) -> "#{key}=#{json_stringify(get(notes, key))}",
      filter(
        fn(key)
          value = get(notes, key)
          starts_with?(
            key,
            "container.apparmor.security.beta.kubernetes.io/"
          ) and
            value !=
              "" and
            value != "runtime/default" and not starts_with?(value, "localhost/")
        end,
        if map?(notes)
          keys(notes)
        else
          []
        end
      )
    )
  )
  setters = append(
    who(
      bad?(security(pod.spec, path)),
      names_where(pod.spec, (c) -> bad?(security(c, path)))
    ),
    if length(marked) != 0
      [several("annotation", marked)]
    else
      []
    end
  )
  if length(setters) != 0
    values = append(one_of(filter(bad?, own_values(pod.spec, path))), marked)
    broken(
      several("forbidden AppArmor profile", values),
      "#{join(setters, " and ")} must not set AppArmor profile type to #{quoted(values)}"
    )
  end
end

def selinux(pod, minor)
  types = append(
    ["", "container_t", "container_init_t", "container_kvm_t"],
    if minor >= 31
      ["container_engine_t"]
    else
      []
    end
  )
  wrong_type = fn(o)
    not at(o, ["type"]).nil? and not member?(at(o, ["type"]), types)
  end
  names = (o, key) -> not at(o, [key]).nil? and at(o, [key]) != ""
  bad? = (o) -> wrong_type(o) or names(o, "user") or names(o, "role")
  path = ["seLinuxOptions"]
  setters = who(
    bad?(security(pod.spec, path)),
    names_where(pod.spec, (c) -> bad?(security(c, path)))
  )
  if length(setters) != 0
    all = own_values(pod.spec, path)
    strange = one_of(map((o) -> o["type"], filter(wrong_type, all)))
    said = append(
      if length(strange) != 0
        ["#{several("type", strange)} #{quoted(strange)}"]
      else
        []
      end,
      if any?((o) -> names(o, "user"), all)
        ["user may not be set"]
      else
        []
      end,
      if any?((o) -> names(o, "role"), all)
        ["role may not be set"]
      else
        []
      end
    )
    broken(
      "seLinuxOptions",
      "#{join(setters, " and ")} set forbidden securityContext.seLinuxOptions: #{join(said, "; ")}"
    )
  end
end

def proc_mount(pod, _minor)
  bad? = (m) -> not m.nil? and m != "Default"
  bad = names_where(pod.spec, (c) -> bad?(security(c, ["procMount"])))
  if length(bad) != 0
    kinds = one_of(
      filter(bad?, map((c) -> security(c, ["procMount"]), containers(pod.spec)))
    )
    broken(
      "procMount",
      "#{several("container", bad)} #{quoted(bad)} must not set securityContext.procMount to #{quoted(kinds)}"
    )
  end
end

@doc """
seccomp_marks: The old annotations by which a pod turns its filter off. They count before 1.19.

    seccomp_marks({"annotations" => {"seccomp.security.alpha.kubernetes.io/pod" => "unconfined"}, "spec" => {}}) #=> ["seccomp.security.alpha.kubernetes.io/pod=\"unconfined\""]
"""
def seccomp_marks(pod)
  notes = at(pod, ["annotations"])
  own = append(
    ["seccomp.security.alpha.kubernetes.io/pod"],
    map(
      (c) -> "container.seccomp.security.alpha.kubernetes.io/#{c["name"]}",
      containers(pod.spec)
    )
  )
  bad? = fn(key)
    value = at(notes, [key])
    not value.nil? and
      not member?(value, %w[runtime/default docker/default]) and
      not starts_with?(value, "localhost/")
  end
  one_of(
    map(
      (key) -> "#{key}=#{json_stringify(at(notes, [key]))}",
      filter(bad?, own)
    )
  )
end

@doc """
filtered?: Whether a kind of seccomp profile is a filter.

    filtered?("Unconfined") #=> false
"""
def filtered?(kind)
  member?(kind, %w[RuntimeDefault Localhost])
end

def seccomp_set(pod)
  path = %w[seccompProfile type]
  bad? = (t) -> not t.nil? and not filtered?(t)
  setters = who(
    bad?(security(pod.spec, path)),
    names_where(pod.spec, (c) -> bad?(security(c, path)))
  )
  if length(setters) != 0
    values = one_of(filter(bad?, own_values(pod.spec, path)))
    broken(
      "seccompProfile",
      "#{join(setters, " and ")} must not set securityContext.seccompProfile.type to #{quoted(values)}"
    )
  end
end

def seccomp_baseline(pod, minor)
  if minor >= 19
    seccomp_set(pod)
  else
    marks = seccomp_marks(pod)
    if length(marks) != 0
      broken(
        "seccompProfile",
        "forbidden #{several("annotation", marks)} #{join(marks, ", ")}"
      )
    end
  end
end

def seccomp_restricted(pod, minor)
  path = %w[seccompProfile type]
  set = seccomp_set(pod)
  if minor >= 25 and windows?(pod.spec)
    nil
  elsif set != nil
    set
  elsif security(pod.spec, path).nil?
    bare = names_where(pod.spec, (c) -> security(c, path).nil?)
    if length(bare) != 0
      broken(
        "seccompProfile",
        "pod or #{several("container", bare)} #{quoted(bare)} must set securityContext.seccompProfile.type to \"RuntimeDefault\" or \"Localhost\""
      )
    end
  end
end

@doc """
safe_sysctls: The kernel settings a pod may change, each with the version that let it.

    member?([27, "net.ipv4.ip_local_reserved_ports"], safe_sysctls) #=> true
"""
def safe_sysctls()
  [
    [0, "kernel.shm_rmid_forced"],
    [0, "net.ipv4.ip_local_port_range"],
    [0, "net.ipv4.tcp_syncookies"],
    [0, "net.ipv4.ping_group_range"],
    [0, "net.ipv4.ip_unprivileged_port_start"],
    [27, "net.ipv4.ip_local_reserved_ports"],
    [29, "net.ipv4.tcp_keepalive_time"],
    [29, "net.ipv4.tcp_fin_timeout"],
    [29, "net.ipv4.tcp_keepalive_intvl"],
    [29, "net.ipv4.tcp_keepalive_probes"],
    [32, "net.ipv4.tcp_rmem"],
    [32, "net.ipv4.tcp_wmem"]
  ]
end

def sysctls(pod, minor)
  safe = map((r) -> r[1], filter((r) -> r[0] <= minor, safe_sysctls))
  asked = security(pod.spec, ["sysctls"])
  bad = filter(
    (name) -> not member?(name, safe),
    map(
      (s) -> s["name"],
      if asked.nil?
        []
      else
        asked
      end
    )
  )
  if length(bad) != 0
    broken("forbidden sysctls", join(bad, ", "))
  end
end

def escalation(pod, minor)
  bad = names_where(
    pod.spec,
    (c) -> security(c, ["allowPrivilegeEscalation"]) != false
  )
  if length(bad) != 0 and not (minor >= 25 and windows?(pod.spec))
    broken(
      "allowPrivilegeEscalation != false",
      "#{several("container", bad)} #{quoted(bad)} must set securityContext.allowPrivilegeEscalation=false"
    )
  end
end

def non_root(pod, _minor)
  path = ["runAsNonRoot"]
  setters = who(
    security(pod.spec, path) == false,
    names_where(pod.spec, (c) -> security(c, path) == false)
  )
  bare = names_where(pod.spec, (c) -> security(c, path).nil?)
  if length(setters) != 0
    broken(
      "runAsNonRoot != true",
      "#{join(setters, " and ")} must not set securityContext.runAsNonRoot=false"
    )
  elsif security(pod.spec, path) != true and length(bare) != 0
    broken(
      "runAsNonRoot != true",
      "pod or #{several("container", bare)} #{quoted(bare)} must set securityContext.runAsNonRoot=true"
    )
  end
end

def root_user(pod, _minor)
  path = ["runAsUser"]
  setters = who(
    security(pod.spec, path) == 0,
    names_where(pod.spec, (c) -> security(c, path) == 0)
  )
  if length(setters) != 0
    broken("runAsUser=0", "#{join(setters, " and ")} must not set runAsUser=0")
  end
end

@doc """
checks: Every rule: its name, the level it belongs to, the minor version it began with, the rule of `baseline` it stands in for, and what judges it. The order is upstream's, by name within a level.

    length(checks) #=> 18
"""
def checks()
  [
    ["appArmorProfile", "baseline", 0, nil, app_armor],
    ["capabilities_baseline", "baseline", 0, nil, capabilities_baseline],
    ["hostNamespaces", "baseline", 0, nil, host_namespaces],
    ["hostPathVolumes", "baseline", 0, nil, host_path],
    ["hostPorts", "baseline", 0, nil, host_ports],
    ["hostProbesAndHostLifecycle", "baseline", 34, nil, host_probes],
    ["privileged", "baseline", 0, nil, privileged],
    ["procMount", "baseline", 0, nil, proc_mount],
    ["seLinuxOptions", "baseline", 0, nil, selinux],
    ["seccompProfile_baseline", "baseline", 0, nil, seccomp_baseline],
    ["sysctls", "baseline", 0, nil, sysctls],
    ["windowsHostProcess", "baseline", 0, nil, host_process],
    ["allowPrivilegeEscalation", "restricted", 8, nil, escalation],
    [
      "capabilities_restricted",
      "restricted",
      22,
      "capabilities_baseline",
      capabilities_restricted
    ],
    [
      "restrictedVolumes",
      "restricted",
      0,
      "hostPathVolumes",
      restricted_volumes
    ],
    ["runAsNonRoot", "restricted", 0, nil, non_root],
    ["runAsUser", "restricted", 23, nil, root_user],
    [
      "seccompProfile_restricted",
      "restricted",
      19,
      "seccompProfile_baseline",
      seccomp_restricted
    ]
  ]
end

@doc """
in_force: The rules a level holds a pod to at a version.

    length(in_force("privileged", 34)) #=> 0
"""
def in_force(level, minor)
  held = filter(
    (row) -> rank(row[1]) <= rank(level) and row[2] <= minor,
    checks
  )
  replaced = map((row) -> row[3], held)
  if rank(level) == 0
    []
  else
    filter((row) -> not member?(row[0], replaced), held)
  end
end

@doc """
breaches: What a pod breaks of a level at a version.

    breaches("baseline", 34, {"spec" => {"hostPID" => true}}) #=> [{"reason" => "host namespaces", "detail" => "hostPID=true"}]
"""
def breaches(level, minor, pod)
  filter(
    (b) -> not b.nil?,
    map((row) -> row[4](pod, minor), in_force(level, minor))
  )
end

@doc """
in_words: The broken rules in one sentence.

    in_words([{"reason" => "a", "detail" => "b"}, {"reason" => "c", "detail" => ""}]) #=> "a (b), c"
"""
def in_words(found)
  join(
    map(
      fn(b)
        if b.detail == ""
          b.reason
        else
          "#{b.reason} (#{b.detail})"
        end
      end,
      found
    ),
    ", "
  )
end

@doc """
minor_of: The minor version a word names: the newest for `latest`, nil for what is no version.

    minor_of("latest") #=> 34
    minor_of("v1.25") #=> 25
    minor_of("v1.99") #=> 34
    minor_of("1.25") #=> nil
    minor_of("v1.025") #=> nil
"""
def minor_of(word)
  if word == "latest"
    newest
  else
    digits = drop(3, chars(word))
    known = "0123456789"
    if not starts_with?(word, "v1.") or
        length(digits) == 0 or
        length(digits) > 1 and digits[0] == "0" or
        not every?((c) -> text_index(known, c, 0) != nil, digits)
      nil
    else
      asked = reduce((n, c) -> n * 10 + text_index(known, c, 0), 0, digits)
      if asked > newest
        newest
      else
        asked
      end
    end
  end
end

@doc """
said: What a namespace says of a mode: its level, its version as written, and that version's rules. A level nobody knows holds a pod to `restricted` where it is enforced and to nothing where it only tells.

    said({}, "enforce")["level"] #=> "privileged"
    said({"pod-security.kubernetes.io/enforce" => "tight"}, "enforce")["level"] #=> "restricted"
    said({"pod-security.kubernetes.io/warn" => "tight"}, "warn")["level"] #=> "privileged"
"""
def said(labels, mode)
  level = at(labels, [label(mode)])
  version = at(labels, [label("#{mode}-version")])
  known = version != nil and minor_of(version) != nil
  {
    "level" => if level.nil?
      "privileged"
    elsif member?(level, levels)
      level
    elsif mode == "enforce"
      "restricted"
    else
      "privileged"
    end,
    "version" => if known
      version
    else
      "latest"
    end,
    "minor" => if known
      minor_of(version)
    else
      newest
    end
  }
end

@doc """
warned_about: What a pod is warned about. A namespace that enforces a level and says nothing of a warning warns of the same, so a Deployment is told what its pods will be.

    warned_about({"pod-security.kubernetes.io/enforce" => "baseline"})["level"] #=> "baseline"
"""
def warned_about(labels)
  own = said(labels, "warn")
  enforced = said(labels, "enforce")
  if at(labels, [label("warn")]).nil? and
      member?(at(labels, [label("enforce")]), levels) and
      rank(enforced.level) > 0
    if at(labels, [label("warn-version")]).nil?
      enforced
    else
      {
        "level" => enforced.level,
        "version" => own.version,
        "minor" => own.minor
      }
    end
  else
    own
  end
end

@doc """
judged: What a pod is told of one mode, or nil where it breaks nothing.

    judged({"level" => "baseline", "version" => "latest", "minor" => 34}, {"spec" => {"hostPID" => true}}) #=> "\"baseline:latest\": host namespaces (hostPID=true)"
"""
def judged(mode, pod)
  found = breaches(mode.level, mode.minor, pod)
  if length(found) != 0
    "\"#{mode.level}:#{mode.version}\": #{in_words(found)}"
  end
end

@doc """
images: Each container of a pod with the image it runs. Nothing else of it that a rule reads can change once it is made.

    images({"containers" => [{"name" => "a", "image" => "x:1"}]}) #=> [["a", "x:1"]]
"""
def images(spec)
  map((c) -> [c["name"], at(c, ["image"])], containers(spec))
end

@doc """
settled?: Whether a write leaves a pod that is there already as it was judged. One that was let in is not refused later for a label or a finalizer.

    settled?({"before" => nil, "pod" => {"spec" => {}}}) #=> false
    settled?({"before" => {}, "pod" => {"spec" => {}}}) #=> true
"""
def settled?(facts)
  facts.before != nil and images(facts.before) == images(facts.pod.spec)
end

@doc """
verdict_of: Whether a pod is refused, and what is said beside it. What only makes pods is never refused, it is told.

    verdict_of({"labels" => {}, "pod" => {"spec" => {}}, "before" => nil, "enforce" => true}) #=> {"refused" => nil, "warned" => nil, "audited" => nil}
"""
def verdict_of(facts)
  if settled?(facts)
    {"refused" => nil, "warned" => nil, "audited" => nil}
  else
    told_of(facts)
  end
end

def told_of(facts)
  refused = if facts.enforce
    judged(said(facts.labels, "enforce"), facts.pod)
  end
  {
    "refused" => refused,
    "warned" => if refused.nil?
      judged(warned_about(facts.labels), facts.pod)
    end,
    "audited" => judged(said(facts.labels, "audit"), facts.pod)
  }
end

@doc """
wrong_labels: The labels of a namespace that say nothing readable, each with why.

    wrong_labels({"pod-security.kubernetes.io/enforce" => "tight"}) #=> [["pod-security.kubernetes.io/enforce", "tight", "must be one of privileged, baseline, restricted"]]
    wrong_labels({"pod-security.kubernetes.io/warn-version" => "v2"}) #=> [["pod-security.kubernetes.io/warn-version", "v2", "must be \"latest\" or \"v1.x\""]]
    wrong_labels({"team" => "a"}) #=> []
"""
def wrong_labels(labels)
  flat_map(
    %w[enforce audit warn],
    fn(mode)
      level = at(labels, [label(mode)])
      version = at(labels, [label("#{mode}-version")])
      append(
        if level.nil? or member?(level, levels)
          []
        else
          [[label(mode), level, "must be one of #{join(levels, ", ")}"]]
        end,
        if version.nil? or minor_of(version) != nil
          []
        else
          [
            [
              label("#{mode}-version"),
              version,
              "must be \"latest\" or \"v1.x\""
            ]
          ]
        end
      )
    end
  )
end

@doc """
tightened: The level a namespace enforces from now on, when its running pods have to be looked at for it: a stricter one, or another version of one that holds something.

    tightened({}, {"pod-security.kubernetes.io/enforce" => "baseline"})["level"] #=> "baseline"
    tightened({"pod-security.kubernetes.io/enforce" => "restricted"}, {"pod-security.kubernetes.io/enforce" => "baseline"}) #=> nil
"""
def tightened(before, after)
  old = said(before, "enforce")
  new = said(after, "enforce")
  if new == old or rank(new.level) == 0
    nil
  elsif new.version == old.version and rank(new.level) <= rank(old.level)
    nil
  else
    new
  end
end

@doc """
others: How many more pods a line speaks for.

    others(1) #=> ""
    others(2) #=> " (and 1 other pod)"
    others(4) #=> " (and 3 other pods)"
"""
def others(count)
  if count == 1
    ""
  elsif count == 2
    " (and 1 other pod)"
  else
    " (and #{to_s(count - 1)} other pods)"
  end
end

@doc """
already_there: What is said to whoever tightens a namespace about the pods that run in it. They stay.

    already_there({"name" => "a", "before" => {}, "after" => {}, "pods" => [], "running" => 0}) #=> []
"""
def already_there(facts)
  mode = tightened(facts.before, facts.after)
  if mode.nil?
    []
  else
    told = filter(
      (row) -> row[1] != "",
      map(
        fn(pod)
          [
            pod["name"],
            join(
              map((b) -> b.reason, breaches(mode.level, mode.minor, pod)),
              ", "
            )
          ]
        end,
        facts.pods
      )
    )
    lines = map(
      fn(why)
        names = sort(map((r) -> r[0], filter((r) -> r[1] == why, told)))
        "#{names[0]}#{others(length(names))}: #{why}"
      end,
      one_of(map((r) -> r[1], told))
    )
    unread = if facts.running > length(facts.pods)
      [
        "new PodSecurity enforce level only checked against the first #{to_s(length(facts.pods))} of #{to_s(facts.running)} existing pods"
      ]
    else
      []
    end
    if length(lines) == 0
      unread
    else
      append(
        unread,
        [
          "existing pods in namespace \"#{facts.name}\" violate the new PodSecurity enforce level \"#{mode.level}:#{mode.version}\""
        ],
        sort(lines)
      )
    end
  end
end

def verdict(text)
  json_stringify(verdict_of(json_read(text)))
end

def namespace(text)
  facts = json_read(text)
  json_stringify(
    {
      "wrong" => wrong_labels(facts.after),
      "was_wrong" => wrong_labels(facts.before),
      "told" => already_there(facts)
    }
  )
end

def pod_of(spec)
  {"annotations" => {}, "spec" => spec}
end

def sound()
  {
    "securityContext" => {
      "runAsNonRoot" => true,
      "seccompProfile" => {"type" => "RuntimeDefault"}
    },
    "containers" => [
      {
        "name" => "a",
        "securityContext" => {
          "allowPrivilegeEscalation" => false,
          "capabilities" => {"drop" => ["ALL"]}
        }
      }
    ]
  }
end

test "a pod that says nothing breaks restricted in upstream's words, and baseline in none"
  bare = pod_of({"containers" => [{"name" => "a"}]})
  assert length(breaches("baseline", newest, bare)) == 0
  assert in_words(breaches("restricted", newest, bare)) ==
    "allowPrivilegeEscalation != false (container \"a\" must set securityContext.allowPrivilegeEscalation=false), unrestricted capabilities (container \"a\" must set securityContext.capabilities.drop=[\"ALL\"]), runAsNonRoot != true (pod or container \"a\" must set securityContext.runAsNonRoot=true), seccompProfile (pod or container \"a\" must set securityContext.seccompProfile.type to \"RuntimeDefault\" or \"Localhost\")"
end

test "a sound pod breaks nothing at any version"
  assert every?(
    (minor) -> length(breaches("restricted", minor, pod_of(sound))) == 0,
    [0, 8, 19, 22, 23, 25, 34]
  )
end

test "a level is enforced on a pod and only told to what makes pods"
  labels = {label("enforce") => "restricted"}
  bare = pod_of({"containers" => [{"name" => "a"}]})
  pod = verdict_of(
    {"labels" => labels, "pod" => bare, "before" => nil, "enforce" => true}
  )
  maker = verdict_of(
    {"labels" => labels, "pod" => bare, "before" => nil, "enforce" => false}
  )
  assert pod.refused != nil and pod.warned.nil?
  assert maker.refused.nil? and maker.warned == pod.refused
end

test "a stricter rule of restricted stands in for the one of baseline"
  names = map((row) -> row[0], in_force("restricted", 34))
  assert not member?("hostPathVolumes", names)
  assert member?("restrictedVolumes", names)
  assert member?(
    "seccompProfile_baseline",
    map((row) -> row[0], in_force("restricted", 18))
  )
end

test "already_there"
  assert already_there(
    {"name" => "a", "before" => {}, "after" => {}, "pods" => []}
  ) == []
end

test "others"
  assert others(1) == ""
end

test "tightened"
  assert get(
    tightened({}, {"pod-security.kubernetes.io/enforce" => "baseline"}),
    "level"
  ) == "baseline"
end

test "wrong_labels"
  assert wrong_labels({"pod-security.kubernetes.io/enforce" => "tight"}) ==
    [
      [
        "pod-security.kubernetes.io/enforce",
        "tight",
        "must be one of privileged, baseline, restricted"
      ]
    ]
end

test "judged"
  assert judged(
    {"level" => "baseline", "version" => "latest", "minor" => 34},
    {"spec" => {"hostPID" => true}}
  ) == "\"baseline:latest\": host namespaces (hostPID=true)"
end

test "warned_about"
  assert get(
    warned_about({"pod-security.kubernetes.io/enforce" => "baseline"}),
    "level"
  ) == "baseline"
end

test "said"
  assert said({}, "enforce")["level"] == "privileged"
end

test "minor_of"
  assert minor_of("latest") == 34
end

test "filtered?"
  assert filtered?("Unconfined") == false
end

test "seccomp_marks"
  assert seccomp_marks(
    {
      "annotations" => {
        "seccomp.security.alpha.kubernetes.io/pod" => "unconfined"
      },
      "spec" => {}
    }
  ) == ["seccomp.security.alpha.kubernetes.io/pod=\"unconfined\""]
end

test "probe_hosts"
  assert probe_hosts({"livenessProbe" => {"httpGet" => {"host" => "h"}}}) ==
    ["h"]
end

test "volume_kind"
  assert volume_kind({"name" => "a", "nfs" => {}}) == "nfs"
end

test "own_values"
  assert own_values(
    {
      "securityContext" => {"x" => 1},
      "containers" => [{"securityContext" => {"x" => 2}}]
    },
    ["x"]
  ) == [1, 2]
end

test "windows?"
  assert windows?({"os" => {"name" => "windows"}}) == true
end

test "broken"
  assert broken("privileged", "x")["reason"] == "privileged"
end

test "who"
  assert who(true, ["a"]) == ["pod", "container \"a\""]
end

test "security"
  assert security(
    {"securityContext" => {"privileged" => true}},
    ["privileged"]
  ) == true
end

test "names_where"
  assert names_where({"containers" => [{"name" => "a"}]}, (_c) -> true) == ["a"]
end

test "use_word"
  assert use_word(["a"]) == "uses"
end

test "several"
  assert several("container", ["a"]) == "container"
end

test "one_of"
  assert one_of(%w[b a b]) == %w[a b]
end

test "quoted"
  assert quoted(%w[a b]) == "\"a\", \"b\""
end

test "rows"
  assert rows({}, "volumes") == []
end

test "at"
  assert at({"a" => {"b" => 1}}, %w[a b]) == 1
end

test "rank"
  assert rank("restricted") > rank("baseline") == true
end

test "levels"
  assert levels == %w[privileged baseline restricted]
end

test "a pod that was let in is judged again only when what it runs changes"
  labels = {label("enforce") => "restricted"}
  asked = fn(image, before)
    verdict_of(
      {
        "labels" => labels,
        "pod" => pod_of({"containers" => [{"name" => "a", "image" => image}]}),
        "before" => before,
        "enforce" => true
      }
    ).refused
  end
  was = {"containers" => [{"name" => "a", "image" => "x:1"}]}
  assert asked("x:1", was).nil?
  assert asked("x:2", was) != nil
  assert asked("x:1", nil) != nil
end

test "whoever tightens a namespace is told which running pods break it, and once for each reason"
  pod = (name, spec) -> {"name" => name, "annotations" => {}, "spec" => spec}
  told = already_there(
    {
      "name" => "team",
      "before" => {},
      "after" => {label("enforce") => "baseline"},
      "pods" => [
        pod("b", {"hostPID" => true}),
        pod("a", {"hostPID" => true}),
        pod("c", {})
      ],
      "running" => 4
    }
  )
  assert told ==
    [
      "new PodSecurity enforce level only checked against the first 3 of 4 existing pods",
      "existing pods in namespace \"team\" violate the new PodSecurity enforce level \"baseline:latest\"",
      "a (and 1 other pod): host namespaces"
    ]
end

test "settled?"
  assert settled?({"before" => nil, "pod" => {"spec" => {}}}) == false
end

test "images"
  assert images({"containers" => [{"name" => "a", "image" => "x:1"}]}) ==
    [%w[a x:1]]
end
