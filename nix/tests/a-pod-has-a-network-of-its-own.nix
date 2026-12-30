{ pkgs, module, package, inside ? "machines" }:
let
  inherit (pkgs) lib;
  parts = import ../machines-under-test.nix { inherit pkgs; };
  members = [ "ant" "bee" ];

  # Says who asked, so that a changed address is seen.
  site = pkgs.runCommand "who-asks" { } ''
    mkdir -p $out/cgi-bin
    printf '#!${pkgs.busybox}/bin/sh\necho\necho "$REMOTE_ADDR"\n' > $out/cgi-bin/who
    chmod +x $out/cgi-bin/who
  '';

  serves = port: [ "httpd" "-f" "-p" (toString port) "-h" "${site}" ];

  container = name: command: {
    inherit name command;
    image = "nix:${pkgs.busybox}";
  };

  pod = name: node: spec: {
    apiVersion = "v1";
    kind = "Pod";
    metadata = { inherit name; namespace = "default"; labels.app = name; };
    spec = parts.account inside // {
      nodeName = node;
      terminationGracePeriodSeconds = 1;
      automountServiceAccountToken = false;
    } // spec;
  };

  probed = port: serves: serves // { readinessProbe.httpGet = { path = "/cgi-bin/who"; inherit port; }; };

  list = name: items: pkgs.writeText name (builtins.toJSON { apiVersion = "v1"; kind = "List"; inherit items; });

  objects = list "pods.json" [
    (pod "near" "ant" { containers = [ (probed 8080 (container "near" (serves 8080))) ]; })
    # The same port on the same machine, and a second container beside it.
    (pod "far" "bee" {
      containers = [
        (probed 8080 (container "far" (serves 8080)))
        (container "side" [ "sleep" "1000000" ])
      ];
    })
    (pod "beside" "bee" { containers = [ (probed 8080 (container "beside" (serves 8080))) ]; })
    (pod "of-the-host" "bee" {
      hostNetwork = true;
      containers = [ (container "of-the-host" (serves 8091)) ];
    })
    {
      apiVersion = "v1";
      kind = "Service";
      metadata = { name = "far"; namespace = "default"; };
      spec = { selector.app = "far"; ports = [ { port = 80; targetPort = 8080; } ]; };
    }
  ];

  later = list "later.json" [
    (pod "later" "bee" { containers = [ (probed 8080 (container "later" (serves 8080))) ]; })
  ];
in
pkgs.testers.runNixOSTest {
  name = "a-pod-has-a-network-of-its-own";

  imports = [ (parts.running inside (lib.genAttrs members (name: { nodes, containers, ... }: {
    imports = [
      module
      (parts.memberOf { system = "two"; inherit members name; nodes = nodes // containers; })
    ];
    system.extraDependencies = [ pkgs.busybox site ];
    services.engenho = {
      inherit package;
      config = {
        networking.nativePods = "own";
        runtime = {
          kubeletBackend = "native";
          nativeWorkloads = "outlive";
          closureSignatures = "off";
        };
      };
    };
  }))) ];

  testScript = { nodes, containers, ... }: let all = nodes // containers; in ''
    import ipaddress
    import json

    K = "KUBECONFIG=/var/lib/engenho/kubeconfig timeout 30 kubectl "
    HOST = {"ant": "${all.ant.networking.primaryIPAddress}", "bee": "${all.bee.networking.primaryIPAddress}"}

    def told():
        for m in (ant, bee):
            print(m.execute("ip addr; ip route; ip netns; ls /var/lib/cni/networks/engenho; iptables -t nat -S POSTROUTING; journalctl -u engenho-daemon.service --no-pager -n 120")[1])
        print(ant.execute(K + "get pods -A -o yaml")[1])

    def get(what):
        return json.loads(ant.succeed(K + f"get {what} -o json"))

    def until(machine, command):
        try:
            return machine.wait_until_succeeds(command, timeout=300)
        except Exception:
            told()
            raise

    def where():
        return {p["metadata"]["name"]: p["status"].get("podIP") for p in get("pods")["items"]}

    ant.start()
    ant.wait_for_unit("engenho-daemon.service")
    bee.start()
    bee.wait_for_unit("engenho-daemon.service")
    until(ant, K + "wait --for=condition=Ready node/ant node/bee --timeout=20s")

    ant.succeed(K + "apply -f ${objects}")
    until(ant, K + "wait --for=condition=Ready pod/near pod/far pod/beside pod/of-the-host --timeout=20s")
    ranges = {n["metadata"]["name"]: ipaddress.ip_network(n["spec"]["podCIDR"]) for n in get("nodes")["items"]}
    at = where()
    for name, node in [("near", "ant"), ("far", "bee"), ("beside", "bee")]:
        assert ipaddress.ip_address(at[name]) in ranges[node], f"{name} has an address of its node: {at} {ranges}"
    assert at["far"] != at["beside"], f"an address each: {at}"
    assert at["of-the-host"] == HOST["bee"], f"a pod that asks for its machine's network has it: {at}"

    def is_seen_as_itself(by, url):
        seen = until(ant, K + f"exec {by} -- wget -T 5 -qO- {url}").strip().strip("[]").removeprefix("::ffff:")
        assert seen == at[by], f"{url} saw {seen!r}, and {by} is {at[by]!r}"

    def all_reach_each_other():
        is_seen_as_itself("near", f"http://{at['far']}:8080/cgi-bin/who")
        is_seen_as_itself("far", f"http://{at['near']}:8080/cgi-bin/who")
        is_seen_as_itself("beside", f"http://{at['far']}:8080/cgi-bin/who")
        vip = get("service/far")["spec"]["clusterIP"]
        is_seen_as_itself("near", f"http://{vip}/cgi-bin/who")
        is_seen_as_itself("beside", f"http://{vip}/cgi-bin/who")
        until(ant, K + f"exec far -c far -- wget -T 5 -qO- http://{vip}/cgi-bin/who")

    with subtest("each has its own ports and its own loopback, and the containers of one pod share them"):
        all_reach_each_other()
        until(ant, K + "exec far -c side -- wget -T 5 -qO- http://127.0.0.1:8080/cgi-bin/who")
        ant.fail(K + "exec beside -- wget -T 5 -qO- http://127.0.0.1:8091/cgi-bin/who")
        bee.fail("curl -sf -m 5 http://127.0.0.1:8080/cgi-bin/who")

    with subtest("a pod is told an API server that it reaches"):
        told_of = ant.succeed(K + "exec near -- sh -c 'echo $KUBERNETES_SERVICE_HOST $KUBERNETES_SERVICE_PORT'").split()
        until(ant, K + f"exec near -- nc -z -w 5 {told_of[0]} {told_of[1]}")

    with subtest("the network stays while engenho starts again"):
        pids = bee.succeed("pgrep -x sleep").split()
        bee.succeed("systemctl restart engenho-daemon.service")
        until(ant, K + "wait --for=condition=Ready node/bee pod/far pod/beside --timeout=20s")
        assert bee.succeed("pgrep -x sleep").split() == pids, "no pod started again"
        assert where() == at, f"{where()} was {at}"
        again = [c["restartCount"] for p in get("pods")["items"] for c in p["status"]["containerStatuses"]]
        assert not any(again), f"nothing started again: {again}"
        all_reach_each_other()

    with subtest("the network of a pod that is gone is taken, and its address is free"):
        ant.succeed(K + "delete pod beside --wait=true --timeout=25s")
        until(bee, "test $(ip netns list | grep -c engenho-) -eq 1")
        until(bee, "test $(ls -d /sys/class/net/epod* | wc -l) -eq 1")
        ant.succeed(K + "apply -f ${later}")
        until(ant, K + "wait --for=condition=Ready pod/later --timeout=20s")
        assert where()["later"] == at["beside"], f"the lowest free address is taken: {where()} {at}"
        is_seen_as_itself("near", f"http://{at['far']}:8080/cgi-bin/who")
  '';
}
