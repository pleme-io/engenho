{ pkgs, before, after }:
let
  inherit (pkgs) lib;

  old = [ "ant" "bee" "cat" ];
  new = [ "dog" "eel" "fox" ];
  members = old ++ new;
  replaces = lib.listToAttrs (lib.zipListsWith lib.nameValuePair new old);

  daemon = engenho: engenho.packages.${pkgs.stdenv.hostPlatform.system}.default;

  mesh = nodes: name: "${nodes.${name}.networking.primaryIPAddress}:7946";

  ca = pkgs.runCommand "the-ca-of-the-test" { nativeBuildInputs = [ pkgs.openssl ]; } ''
    mkdir $out
    openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out $out/ca.key
    openssl req -x509 -new -key $out/ca.key -days 36500 -subj "/CN=engenho-ca" \
      -addext "keyUsage=critical,keyCertSign,cRLSign" -out $out/ca.crt
  '';

  member = engenho: name: { nodes, ... }: {
    imports = [ engenho.nixosModules.engenho ];
    networking.firewall.enable = false;
    virtualisation = { memorySize = 1024; cores = 1; };
    environment.systemPackages = [ pkgs.kubectl ];
    systemd.tmpfiles.rules = [
      "d /var/lib/shared-ca 0700 root root -"
      "C /var/lib/shared-ca/ca.crt 0600 root root - ${ca}/ca.crt"
      "C /var/lib/shared-ca/ca.key 0600 root root - ${ca}/ca.key"
    ];
    services.engenho = {
      enable = true;
      package = daemon engenho;
      daemon.enable = true;
      config = {
        cluster.shared = {
          name = "upgraded";
          caCertPath = "/var/lib/shared-ca/ca.crt";
          caKeyPath = "/var/lib/shared-ca/ca.key";
          identityKeyPath = "/var/lib/engenho-mesh/node.key";
          seeds = lib.optionals (name != "ant") (map (mesh nodes) (lib.remove name members));
        } // lib.optionalAttrs (replaces ? ${name}) { replaces = replaces.${name}; };
        fabric.quic.bind = mesh nodes name;
        runtime = {
          nodeName = name;
          listenAddr = "0.0.0.0:6443";
          kubeletBackend = "fake";
          tls.extraSans = [ nodes.${name}.networking.primaryIPAddress ];
        };
      };
    };
  };

  # Writes without a pause, through each member in turn, and keeps what was
  # promised to it and how long each write took. It is told who is a member the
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
            kept.write(json.dumps({"name": name, "through": member, "took": time.monotonic() - began}) + "\n")
            n += 1
            time.sleep(0.05)
  '';
in
assert lib.assertMsg (daemon before != daemon after)
  "both sides are one engenho: `before` in flake.nix names a commit with the same code";
pkgs.testers.runNixOSTest {
  name = "two-versions-of-engenho-share-one-system-while-it-is-upgraded";

  nodes =
    lib.genAttrs old (member before)
    // lib.genAttrs new (member after)
    // {
      client = {
        virtualisation = { memorySize = 512; cores = 1; };
        environment.systemPackages = [ client ];
      };
    };

  testScript = { nodes, ... }: ''
    import json

    ADDRESS = json.loads('${builtins.toJSON (lib.genAttrs members (name: nodes.${name}.networking.primaryIPAddress))}')
    MACHINE = {m.name: m for m in [ant, bee, cat, dog, eel, fox]}
    K = "KUBECONFIG=/var/lib/engenho/kubeconfig timeout 20 kubectl "
    LONGEST_WRITE = 10.0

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
    pki = "/var/lib/engenho/pki"
    for source, target in [("/var/lib/shared-ca/ca.crt", "ca.crt"), (f"{pki}/admin.crt", "admin.crt"), (f"{pki}/admin.key", "admin.key")]:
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
    for goes, comes in replaced:
        with subtest(f"{comes} comes, and {goes} goes after"):
            start(comes)
            writes_through([*here, comes])
            here = [comes, *(name for name in here if name != goes)]
            settled(MACHINE[comes], here, 3)
            MACHINE[goes].wait_until_succeeds("test -e /var/lib/engenho-mesh/let-go", timeout=120)
            MACHINE[goes].shutdown()
            writes_through(here)
            writes_go_on()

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
  '';
}
