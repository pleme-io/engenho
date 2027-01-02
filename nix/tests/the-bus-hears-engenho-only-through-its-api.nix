{ pkgs, module, package, carrier, chart, inside ? "machines" }:
let
  inherit (pkgs) lib;
  parts = import ../machines-under-test.nix { inherit pkgs; };
  life = { proveEvery = 2; open = 12; quiet = 4; closing = 4; proving = 600; };

  engenho = { config, ... }: {
    imports = [ module ];
    networking.firewall.enable = false;
    environment.systemPackages = [ pkgs.kubectl pkgs.kubernetes-helm pkgs.openssl ];
    system.extraDependencies = [ carrier ];
    services.engenho = {
      enable = true;
      inherit package;
      daemon.enable = true;
      config = {
        networking.nativePods = "own";
        runtime = {
          kubeletBackend = "native";
          nodeName = config.networking.hostName;
          advertiseAddress = config.networking.primaryIPAddress;
          closureSignatures = "off";
          nativeMounts = "every_pod";
        } // lib.optionalAttrs (inside == "containers") { nativeAccounts = "10000-59999"; };
      };
    };
  };
in
pkgs.testers.runNixOSTest {
  name = "the-bus-hears-engenho-only-through-its-api";

  imports = [ (parts.running inside {
    here = { imports = [ engenho ]; services.nats.enable = true; };
    there = engenho;
  }) ];

  testScript = { nodes, containers, ... }: ''
    import json

    K = "KUBECONFIG=/var/lib/engenho/kubeconfig timeout 60 kubectl "
    H = "KUBECONFIG=/var/lib/engenho/kubeconfig HOME=/root timeout 120 helm "
    SERVER = "nats://${(nodes // containers).here.networking.primaryIPAddress}:4222"
    UNTIL = "2999-01-01T00:00:00Z"

    def until(machine, command, timeout=240):
        try:
            return machine.wait_until_succeeds(command, timeout=timeout)
        except Exception:
            for m in (here, there):
                print(m.execute(K + "get systems,neighbours,hellos,pods -A -o yaml; " + K + "logs deployment/bus; journalctl -u engenho-daemon.service --no-pager -n 80")[1])
            raise

    def put(machine, thing):
        machine.succeed(f"cat > /tmp/thing.json <<'END'\n{json.dumps({'apiVersion': 'engenho.io/v1', **thing})}\nEND")
        until(machine, K + "apply -f /tmp/thing.json", timeout=60)

    def founded(machine, kind):
        machine.succeed("openssl genpkey -algorithm ed25519 -out /tmp/founding.pem")
        key = machine.succeed("openssl pkey -in /tmp/founding.pem -pubout -outform DER | base64 -w0").strip()
        put(machine, {"kind": "System", "metadata": {"name": "this"}, "spec": {"foundingKey": key, "type": kind}})
        known = until(machine, K + "get system this -o jsonpath='{.status.id}' | grep .").strip()
        following = until(machine, K + "get system this -o jsonpath='{.status.next}' | grep .").strip()
        machine.succeed(f"printf 'engenho.io/v1 signer\\n%s\\n%s\\n%s\\n' '{known}' '{following}' '{UNTIL}' > /tmp/said")
        proof = machine.succeed("openssl pkeyutl -sign -rawin -inkey /tmp/founding.pem -in /tmp/said | base64 -w0").strip()
        put(machine, {"kind": "System", "metadata": {"name": "this"}, "spec": {"foundingKey": key, "type": kind, "signer": {"key": following, "until": UNTIL, "proof": proof}}})
        return key

    def names(machine, key):
        put(machine, {"kind": "Neighbour", "metadata": {"name": "other"}, "spec": {"foundingKey": key, "life": ${builtins.toJSON life}}})

    def tie(machine, state):
        until(machine, K + f"get neighbour other -o jsonpath='{{.status.tie.state}}' | grep -x '{state}'")

    # Asked with the token of the account, and with nothing of the administrator.
    def may(machine, what):
        token = machine.succeed(K + "create token bus").strip()
        said = machine.execute(f"kubectl --kubeconfig /dev/null --server https://127.0.0.1:6443 --insecure-skip-tls-verify --token '{token}' auth can-i {what} -A 2>/dev/null")[1].strip()
        said = said.split(" ")[0]
        assert said in ("yes", "no"), said
        return said == "yes"

    here.wait_for_unit("nats.service")
    for machine in (here, there):
        machine.wait_for_unit("engenho-daemon.service")
        until(machine, K + "wait --for=condition=Ready node --all --timeout=10s")
    first, second = founded(here, "site"), founded(there, "site")
    names(here, second)
    names(there, first)

    with subtest("engenho has no bus in it, and without one nobody is heard"):
        for machine in (here, there):
            machine.fail("grep -rc -e 'engenho[.]word[.]' -e async_nats ${package}/bin")
        here.succeed("grep -rc 'engenho[.]word[.]' ${carrier}/bin")
        here.sleep(5)
        here.fail(K + "get hellos -o name | grep .")

    with subtest("a pod carries their words, and both are neighbours"):
        for machine in (here, there):
            machine.succeed(H + f"install bus ${chart} --set 'servers={{{SERVER}}}' --set everySeconds=1")
            until(machine, K + "rollout status deployment/bus --timeout=10s")
        for machine in (here, there):
            tie(machine, "open")

    with subtest("its account reads neighbours, writes what they say, and nothing more"):
        for what in ("list neighbours", "watch neighbours", "create hellos", "patch hellos", "create news", "patch news"):
            assert may(here, what), what
        for what in ("get secrets", "list secrets", "list pods", "update neighbours", "patch neighbours", "patch systems", "delete hellos", "list hellos", "list offers", "create offers", "list services"):
            assert not may(here, what), what

    with subtest("without it the tie wears away, engenho goes on, and the next one begins where it was"):
        here.succeed(H + "uninstall bus")
        # It closes, and then asks again for as long as both are named.
        tie(here, "proving")
        tie(there, "proving")
        for machine in (here, there):
            machine.succeed(K + "wait --for=condition=Ready node --all --timeout=10s")
        here.succeed(H + f"install bus ${chart} --set 'servers={{{SERVER}}}' --set everySeconds=1")
        tie(here, "open")
        tie(there, "open")
  '';
}
