{ pkgs, module, package }:
let
  inherit (pkgs) lib;
  parts = import ../machines-under-test.nix { inherit pkgs; };
  members = [ "ant" "bee" "cat" ];
in
pkgs.testers.runNixOSTest {
  name = "engenhos-that-all-lost-each-other-keep-their-stores-and-their-seats";

  nodes = lib.genAttrs members (name: { nodes, ... }: {
    imports = [ module (parts.memberOf { system = "lost"; inherit members name nodes; }) ];
    virtualisation = { memorySize = 1024; cores = 1; };
    environment.systemPackages = [ pkgs.iptables ];
    services.engenho = { inherit package; config.runtime.kubeletBackend = "fake"; };
  });

  testScript = ''
    import json

    ALL = [ant, bee, cat]
    K = "KUBECONFIG=/var/lib/engenho/kubeconfig timeout 20 kubectl "
    LONGER_THAN_ANY_LEASE = 90

    def nodes_seen_by(machine):
        status, out = machine.execute(K + "get nodes -o json")
        return json.loads(out)["items"] if status == 0 else []

    def members_seen_by(machine):
        return {
            n["metadata"]["name"]: (n["metadata"]["uid"], *(n["metadata"]["annotations"].get(f"engenho.io/{what}") for what in ("member", "seat")))
            for n in nodes_seen_by(machine)
        }

    def whole(machine):
        def look(last):
            nodes = nodes_seen_by(machine)
            ready = [any(c["type"] == "Ready" and c["status"] == "True" for c in n.get("status", {}).get("conditions", [])) for n in nodes]
            seats = [n["metadata"].get("annotations", {}).get("engenho.io/seat") for n in nodes]
            fine = len(nodes) == 3 and all(ready) and seats.count("votes") == 3
            if last and not fine:
                print(nodes)
                for m in ALL:
                    print(m.execute("journalctl -u engenho-daemon.service --no-pager -n 60")[1])
            return fine
        retry(look, timeout_seconds=300)

    def daemon(machine):
        return machine.succeed("systemctl show -p MainPID --value engenho-daemon.service").strip()

    def writes(machine, name):
        return machine.execute(K + f"create configmap {name}")[0] == 0

    for m in ALL:
        m.start()
        m.wait_for_unit("engenho-daemon.service")
    whole(ant)
    for m in ALL:
        m.wait_until_succeeds(K + f"create configmap through-{m.name}", timeout=60)
    before = members_seen_by(ant)
    lives = {m.name: daemon(m) for m in ALL}

    for m in ALL:
        m.succeed("iptables -I INPUT -p udp --dport 7946 -j DROP; iptables -I INPUT -p udp --sport 7946 -j DROP; iptables -I OUTPUT -p udp --dport 7946 -j DROP")
    for m in ALL:
        m.wait_until_fails(K + f"create configmap alone-{m.name}", timeout=60)
    ant.sleep(LONGER_THAN_ANY_LEASE)
    for m in ALL:
        assert not writes(m, f"still-alone-{m.name}"), f"{m.name} wrote without the others"
        assert not m.succeed("ls /var/lib/engenho-mesh").count("let-go"), f"{m.name} took silence for a goodbye"

    for m in ALL:
        m.succeed("iptables -D INPUT -p udp --dport 7946 -j DROP; iptables -D INPUT -p udp --sport 7946 -j DROP; iptables -D OUTPUT -p udp --dport 7946 -j DROP")
    whole(ant)
    for m in ALL:
        assert daemon(m) == lives[m.name], f"{m.name} started again"
        assert members_seen_by(m) == before, f"{members_seen_by(m)} was {before}"
        m.succeed(K + "get configmap through-ant through-bee through-cat")
        m.wait_until_succeeds(K + f"create configmap together-{m.name}", timeout=60)
  '';
}
