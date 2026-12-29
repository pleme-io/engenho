# Every machine of a system of three is replaced, one after the other, while
# clients write and read through all of them. With `services` they also hold a
# watch open, and every machine asks a Service whose pods must move each time.
# With `cuts`, links between the members are cut while both versions serve.
{ pkgs, name, before, after, services ? false, cuts ? false }:
let
  inherit (pkgs) lib;

  old = [ "ant" "bee" "cat" ];
  new = [ "dog" "eel" "fox" ];
  members = old ++ new;
  replaces = lib.listToAttrs (lib.zipListsWith lib.nameValuePair new old);

  daemon = engenho: engenho.packages.${pkgs.stdenv.hostPlatform.system}.default;

  parts = import ./machines-under-test.nix { inherit pkgs; };

  member = engenho: name: { nodes, ... }: {
    imports = [
      engenho.nixosModules.engenho
      (parts.memberOf {
        system = "upgraded";
        inherit members name nodes;
        shared = lib.optionalAttrs (replaces ? ${name}) { replaces = replaces.${name}; };
      })
    ];
    virtualisation = {
      memorySize = 1024;
      cores = 1;
      additionalPaths = lib.optionals services [ answers asks ];
    };
    systemd.tmpfiles.rules = [ "d /var/asked 1777 root root -" ];
    services.engenho = {
      package = daemon engenho;
      config.runtime = (if services then {
        kubeletBackend = "native";
        closureSignatures = "off";
        hostPathAllowlist = [ "/var/asked" ];
      } else { kubeletBackend = "fake"; })
        // lib.optionalAttrs (services || replaces ? ${name}) { tokenKeysOverlapSeconds = 5; };
    };
  };

  answers = pkgs.writers.writePython3Bin "answers" { } ''
    import http.server


    class Answers(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("content-length", "2")
            self.end_headers()
            self.wfile.write(b"ok")


    http.server.ThreadingHTTPServer(("", 8090), Answers).serve_forever()
  '';

  # Asks the Service again and again and keeps every answer.
  asks = pkgs.writers.writePython3Bin "asks" { flakeIgnore = [ "E501" ]; } ''
    import os
    import sys
    import time
    import urllib.request

    with open(f"/var/asked/{os.getpid()}", "a", buffering=1) as kept:
        while True:
            try:
                with urllib.request.urlopen(sys.argv[1], timeout=2) as answer:
                    kept.write(f"{answer.status}\n")
            except OSError as refused:
                kept.write(f"{time.time():.1f} {refused!r}\n")
            time.sleep(0.05)
  '';

  native = app: more: {
    automountServiceAccountToken = false;
    terminationGracePeriodSeconds = 10;
  } // more // { containers = [ app ]; };

  labelled = app: { selector.matchLabels = { inherit app; }; template.metadata.labels = { inherit app; }; };

  # Two of the pods that answer are never on one machine, so each machine that
  # goes takes one with it.
  served = pkgs.writeText "served.json" (builtins.toJSON {
    apiVersion = "v1";
    kind = "List";
    items = [
      {
        apiVersion = "v1";
        kind = "Service";
        metadata = { name = "answers"; namespace = "default"; };
        spec = { clusterIP = address; selector.app = "answers"; ports = [ { port = 80; targetPort = 8090; } ]; };
      }
      {
        apiVersion = "apps/v1";
        kind = "Deployment";
        metadata = { name = "answers"; namespace = "default"; };
        spec = lib.recursiveUpdate (labelled "answers") {
          replicas = 2;
          template.spec = native {
            name = "answers";
            image = "nix:${answers}";
            command = [ "answers" ];
            readinessProbe = { httpGet = { path = "/"; port = 8090; }; periodSeconds = 1; };
          } {
            affinity.podAntiAffinity.requiredDuringSchedulingIgnoredDuringExecution = [
              { topologyKey = "kubernetes.io/hostname"; labelSelector.matchLabels.app = "answers"; }
            ];
          };
        };
      }
    ];
  });

  # Apart, so that nobody asks before somebody answers.
  asking = pkgs.writeText "asking.json" (builtins.toJSON {
    apiVersion = "apps/v1";
    kind = "DaemonSet";
    metadata = { name = "asks"; namespace = "default"; };
    spec = lib.recursiveUpdate (labelled "asks") {
      template.spec = native {
        name = "asks";
        image = "nix:${asks}";
        command = [ "asks" "http://${address}/" ];
        volumeMounts = [ { name = "asked"; mountPath = "/var/asked"; } ];
      } {
        volumes = [ { name = "asked"; hostPath.path = "/var/asked"; } ];
      };
    };
  });

  address = "10.43.7.7";

  # Writes without a pause, through each member in turn, reads each write back
  # through the next one, and keeps what was promised to it and how long each
  # took. It is told who is a member the
  # way a load balancer is: a machine that left is taken off after it has gone.
  client = pkgs.writers.writePython3Bin "client" { flakeIgnore = [ "E501" ]; } ''
    import http.client
    import json
    import os
    import ssl
    import time

    trust = ssl.create_default_context(cafile="/root/ca.crt")
    trust.load_cert_chain("/root/admin.crt", "/root/admin.key")
    MAPS = "/api/v1/namespaces/default/configmaps"


    def ask(member, method, path, body=None):
        link = http.client.HTTPSConnection(member, 6443, timeout=2, context=trust)
        try:
            link.request(method, path, body and json.dumps(body), {"content-type": "application/json"})
            answer = link.getresponse()
            return answer.status, answer.read()
        finally:
            link.close()


    n = 0
    with open("/root/kept.jsonl", "a", buffering=1) as kept:
        while not os.path.exists("/root/enough"):
            name = f"w-{n}"
            began = time.monotonic()
            at = n
            while True:
                with open("/root/members") as known:
                    members = known.read().split()
                member = members[at % len(members)]
                at += 1
                try:
                    status, _ = ask(member, "POST", MAPS, {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": name}})
                except (OSError, http.client.HTTPException) as refused:
                    status = 0
                    print(member, name, repr(refused), flush=True)
                if status in (201, 409):
                    break
                time.sleep(0.05)
            read_at = time.monotonic()
            looks = 0
            while True:
                try:
                    status, _ = ask(members[(at + looks) % len(members)], "GET", f"{MAPS}/{name}")
                except (OSError, http.client.HTTPException) as refused:
                    status = 0
                    print("read", name, repr(refused), flush=True)
                looks += 1
                if status == 200:
                    break
                if status == 404:
                    print("LOST", name, flush=True)
                time.sleep(0.05)
            kept.write(json.dumps({"read": time.monotonic() - read_at, "name": name, "through": member, "took": time.monotonic() - began}) + "\n")
            n += 1
            time.sleep(0.05)
  '';

  # Holds a watch open from the first write on, at each member in turn, and
  # keeps the name of everything it is told was added.
  watches = pkgs.writers.writePython3Bin "watches" { flakeIgnore = [ "E501" ]; } ''
    import http.client
    import json
    import os
    import ssl
    import sys

    trust = ssl.create_default_context(cafile="/root/ca.crt")
    trust.load_cert_chain("/root/admin.crt", "/root/admin.key")
    MAPS = "/api/v1/namespaces/default/configmaps?watch=true&allowWatchBookmarks=true&timeoutSeconds=20&resourceVersion="
    version, at = sys.argv[1], 0
    with open("/root/told", "a", buffering=1) as told:
        while not os.path.exists("/root/enough-told"):
            with open("/root/members") as known:
                members = known.read().split()
            at += 1
            link = http.client.HTTPSConnection(members[at % len(members)], 6443, timeout=30, context=trust)
            try:
                link.request("GET", MAPS + version)
                answer = link.getresponse()
                if answer.status != 200:
                    raise OSError(answer.status, answer.read())
                for line in answer:
                    event = json.loads(line)
                    if event["type"] == "ERROR":
                        raise OSError(event)
                    version = event["object"]["metadata"]["resourceVersion"]
                    if event["type"] == "ADDED":
                        told.write(event["object"]["metadata"]["name"] + "\n")
            except (OSError, ValueError, http.client.HTTPException) as refused:
                print(members[at % len(members)], version, repr(refused), flush=True)
            finally:
                link.close()
  '';
in
assert services || lib.assertMsg (daemon before != daemon after)
  "both sides are one engenho: `before` in flake.nix names a commit with the same code";
pkgs.testers.runNixOSTest {
  inherit name;

  nodes =
    lib.genAttrs old (member before)
    // lib.genAttrs new (member after)
    // {
      client = {
        virtualisation = { memorySize = 512; cores = 1; };
        environment.systemPackages = [ client watches ];
      };
    };

  testScript = { nodes, ... }: ''
    import json

    ADDRESS = json.loads('${builtins.toJSON (lib.genAttrs members (name: nodes.${name}.networking.primaryIPAddress))}')
    MACHINE = {m.name: m for m in [ant, bee, cat, dog, eel, fox]}
    K = "KUBECONFIG=/var/lib/engenho/kubeconfig timeout 20 kubectl "
    LONGEST_WRITE = ${if cuts then "30.0" else "10.0"}

    def nodes_seen_by(machine):
        status, out = machine.execute(K + "get nodes -o json")
        return json.loads(out)["items"] if status == 0 else []

    def is_ready(node):
        conditions = node.get("status", {}).get("conditions", [])
        return any(c["type"] == "Ready" and c["status"] == "True" for c in conditions)

    def settled(machine, names, votes):
        def look(last):
            seen = {n["metadata"]["name"]: n for n in nodes_seen_by(machine)}
            seats = [n["metadata"].get("annotations", {}).get("engenho.io/seat") for n in seen.values()]
            whole = set(seen) == set(names) and all(is_ready(n) for n in seen.values())
            if last and not (whole and seats.count("votes") == votes):
                print({name: (is_ready(n), n["metadata"].get("annotations")) for name, n in seen.items()})
                for m in MACHINE.values():
                    if m.is_up():
                        print(m.name, m.execute("journalctl -u engenho-daemon.service --no-pager -n 60")[1])
            return whole and seats.count("votes") == votes
        retry(look, timeout_seconds=300)

    def start(name):
        MACHINE[name].start()
        MACHINE[name].wait_for_unit("engenho-daemon.service")

    start("ant")
    settled(ant, ["ant"], 1)
    start("bee")
    start("cat")
    settled(ant, ["ant", "bee", "cat"], 3)

    client.start()
    client.wait_for_unit("multi-user.target")
    # Its own certificate: one that was given to a machine ends with it.
    ant.succeed(
        "umask 077; cd /root; X=${pkgs.openssl}/bin/openssl; CA=/var/lib/shared-ca/ca;"
        " $X genpkey -algorithm ed25519 -out admin.key"
        " && $X req -new -key admin.key -subj /O=system:masters/CN=a-person -out admin.csr"
        " && printf 'extendedKeyUsage=clientAuth\\n' > admin.ext"
        " && $X x509 -req -in admin.csr -CA $CA.crt -CAkey $CA.key -set_serial 77 -days 30 -extfile admin.ext -out admin.crt"
    )
    for source, target in [("/var/lib/shared-ca/ca.crt", "ca.crt"), ("/root/admin.crt", "admin.crt"), ("/root/admin.key", "admin.key")]:
        text = ant.succeed(f"cat {source}")
        client.succeed(f"umask 077; cat > /root/{target} <<'END'\n{text}\nEND")
    def writes_through(names):
        client.succeed(f"echo {' '.join(ADDRESS[name] for name in names)} > /root/members.new; mv /root/members.new /root/members")

    def writes_go_on(more=60):
        have = int(client.succeed("wc -l < /root/kept.jsonl"))
        try:
            client.wait_until_succeeds(f"test $(wc -l < /root/kept.jsonl) -gt {have + more}", timeout=60)
        except Exception:
            print(client.execute("journalctl -u client.service --no-pager -n 40; tail -n 3 /root/kept.jsonl")[1])
            raise

    here = ["ant", "bee", "cat"]
    replaced = json.loads('${builtins.toJSON (lib.mapAttrsToList (comes: goes: [ goes comes ]) replaces)}')
    writes_through(here)
    client.succeed("touch /root/kept.jsonl; systemd-run --unit=client $(readlink -f $(command -v client))")
    writes_go_on()
    ${lib.optionalString services ''
    ant.succeed(K + "apply -f ${served}")
    ant.wait_until_succeeds(K + "wait --for=condition=Available deployment/answers --timeout=20s", timeout=300)
    ant.wait_until_succeeds("curl -fsS -m 2 http://${address}/", timeout=60)
    ant.succeed(K + "apply -f ${asking}")
    for m in (ant, bee, cat):
        m.wait_until_succeeds("grep -qx 200 /var/asked/*", timeout=300)
    since = json.loads(ant.succeed(K + "get --raw /api/v1/namespaces/default/configmaps"))
    before_the_watch = {item["metadata"]["name"] for item in since["items"]}
    client.succeed(f"systemd-run --unit=watches $(readlink -f $(command -v watches)) {since['metadata']['resourceVersion']}")
    ''}
    asked = {}

    def answers_at(name):
        asked[name] = MACHINE[name].succeed("cat /var/asked/* 2>/dev/null || true").splitlines()

    ${lib.optionalString cuts ''
    cut_with_both = 0

    def link(at, other, what):
        for chain, side in [("INPUT", "-s"), ("OUTPUT", "-d")]:
            MACHINE[at].succeed(f"${pkgs.iptables}/bin/iptables -{what} {chain} {side} {ADDRESS[other]} -j DROP")

    def cut(links):
        for at, other in links:
            link(at, other, "I")
        writes_go_on(20)
        for at, other in links:
            link(at, other, "D")
        settled(MACHINE[links[0][0]], here, 3)
        writes_go_on(20)

    def cut_while_both_serve():
        global cut_with_both
        if not any(name in here for name in ${builtins.toJSON old}):
            return
        cut_with_both += 1
        for name in here:
            others = [other for other in here if other != name]
            with subtest(f"{name} hears {others[0]} no more, then nobody"):
                cut([(name, others[0])])
                cut([(name, other) for other in others])
    ''}
    for goes, comes in replaced:
        with subtest(f"{comes} comes, and {goes} goes after"):
            start(comes)
            writes_through([*here, comes])
            here = [comes, *(name for name in here if name != goes)]
            settled(MACHINE[comes], here, 3)
            MACHINE[goes].wait_until_succeeds("test -e /var/lib/engenho-mesh/let-go", timeout=120)
            answers_at(goes)
            MACHINE[goes].shutdown()
            writes_through(here)
            writes_go_on()
            ${lib.optionalString cuts "cut_while_both_serve()"}

    ${lib.optionalString cuts ''
    assert cut_with_both == 2, f"links were cut while both versions served: {cut_with_both}"
    ''}
    client.succeed("touch /root/enough")
    client.wait_until_fails("systemctl is-active client.service", timeout=60)
    kept = [json.loads(line) for line in client.succeed("cat /root/kept.jsonl").splitlines()]
    print(client.succeed("journalctl -u client.service --no-pager -n 60"))
    longest = max(kept, key=lambda write: write["took"])
    by = {name: sum(1 for w in kept if w["through"] == at) for name, at in ADDRESS.items()}
    print(f"{len(kept)} writes, through {by}; the longest took {longest['took']:.2f} s")
    assert all(by.values()), f"every member of both versions took writes: {by}"
    assert longest["took"] < LONGEST_WRITE, f"a write waited: {longest}"

    promised = {write["name"] for write in kept}
    for name in here:
        listed = MACHINE[name].succeed(K + "get configmaps -o name --chunk-size=0").split()
        there = {line.removeprefix("configmap/") for line in listed}
        assert promised <= there, f"{name} lost {sorted(promised - there)[:5]}"

    slowest = max(kept, key=lambda write: write["read"])
    assert slowest["read"] < LONGEST_WRITE, f"a read waited: {slowest}"
    lost = client.succeed("journalctl -u client.service --no-pager | grep LOST || true")
    assert not lost, f"what was written was not there for the next reader: {lost}"
    ${lib.optionalString services ''
    wanted = promised - before_the_watch
    try:
        client.wait_until_succeeds(f"test $(wc -l < /root/told) -ge {len(wanted)}", timeout=60)
    finally:
        print(client.execute("journalctl -u watches.service --no-pager -n 60")[1])
    told = client.succeed("cat /root/told").split()
    assert len(told) == len(set(told)), "the watch told of something twice"
    assert wanted <= set(told), f"the watch missed {sorted(wanted - set(told))[:5]}"

    for name in here:
        answers_at(name)
    for name, answers in asked.items():
        refused = [answer for answer in answers if answer != "200"]
        print(f"{name}: {len(answers)} requests to the service, {len(refused)} refused")
        assert "200" in answers, f"{name} asked nobody"
    assert not any(answer != "200" for answers in asked.values() for answer in answers), f"{asked}"
    ''}
  '';
}
