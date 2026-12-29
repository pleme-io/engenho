{ pkgs, module, package }:
let
  inherit (pkgs) lib;
  parts = import ../machines-under-test.nix { inherit pkgs; };
  members = [ "ant" "bee" ];

  # Says who asked, so that a changed address is seen.
  answers = port: lib.concatStringsSep "\n" [
    "mkdir -p /w/cgi-bin"
    "printf '#!/bin/sh\\necho\\necho \"$REMOTE_ADDR\"\\n' > /w/cgi-bin/who"
    "chmod +x /w/cgi-bin/who"
    "exec httpd -f -p ${toString port} -h /w"
  ];

  pod = name: node: command: {
    apiVersion = "v1";
    kind = "Pod";
    metadata = { inherit name; namespace = "default"; labels.app = name; };
    spec = {
      nodeName = node;
      terminationGracePeriodSeconds = 1;
      automountServiceAccountToken = false;
      securityContext = { runAsUser = 1000; runAsGroup = 1000; runAsNonRoot = true; fsGroup = 1000; };
      containers = [
        {
          inherit name command;
          image = "docker.io/library/conformance:1";
          imagePullPolicy = "Never";
          securityContext = { allowPrivilegeEscalation = false; capabilities.drop = [ "ALL" ]; };
          volumeMounts = [ { name = "w"; mountPath = "/w"; } ];
        }
      ];
      volumes = [ { name = "w"; emptyDir = { }; } ];
    };
  };

  native = {
    apiVersion = "v1";
    kind = "Pod";
    metadata = { name = "native"; namespace = "default"; };
    spec = {
      nodeName = "bee";
      runtimeClassName = "native";
      terminationGracePeriodSeconds = 1;
      automountServiceAccountToken = false;
      containers = [ { name = "native"; image = "nix:${pkgs.busybox}"; command = [ "httpd" "-f" "-p" "8090" "-h" "/" ]; } ];
    };
  };

  service = {
    apiVersion = "v1";
    kind = "Service";
    metadata = { name = "far"; namespace = "default"; };
    spec = { selector.app = "far"; ports = [ { port = 80; targetPort = 8080; } ]; };
  };

  objects = pkgs.writeText "pods.json" (builtins.toJSON {
    apiVersion = "v1";
    kind = "List";
    items = [
      (pod "near" "ant" [ "/bin/sh" "-c" (answers 8080) ])
      (pod "far" "bee" [ "/bin/sh" "-c" (answers 8080) ])
      (pod "beside" "bee" [ "/bin/sh" "-c" (answers 8080) ])
      native
      service
    ];
  });
in
pkgs.testers.runNixOSTest {
  name = "a-pod-on-one-machine-reaches-a-pod-on-another";

  nodes = lib.genAttrs members (name: { nodes, ... }: {
    imports = [
      module
      parts.containerd
      (parts.memberOf { system = "two"; inherit members name nodes; })
    ];
    virtualisation = { memorySize = 2048; cores = 2; diskSize = 4096; };
    services.engenho = {
      inherit package;
      config = {
        networking.cniConfig = "/etc/cni/net.d/10-engenho.conflist";
        runtime = {
          kubeletBackend = "cri";
          closureSignatures = "off";
          runtimeClasses = [ { name = "native"; backend = "native"; } ];
        };
      };
    };
  });

  testScript = { nodes, ... }: ''
    import ipaddress
    import json

    K = "KUBECONFIG=/var/lib/engenho/kubeconfig timeout 30 kubectl "
    HOST = {"ant": "${nodes.ant.networking.primaryIPAddress}", "bee": "${nodes.bee.networking.primaryIPAddress}"}

    def told():
        for m in (ant, bee):
            print(m.execute("ip route; iptables -t nat -S POSTROUTING; cat /etc/cni/net.d/*; journalctl -u engenho-daemon.service --no-pager -n 80")[1])

    def get(what):
        return json.loads(ant.succeed(K + f"get {what} -o json"))

    def until(machine, command):
        try:
            return machine.wait_until_succeeds(command, timeout=300)
        except Exception:
            told()
            raise

    ant.start()
    ant.wait_for_unit("engenho-daemon.service")
    bee.start()
    bee.wait_for_unit("engenho-daemon.service")
    until(ant, K + "wait --for=condition=Ready node/ant node/bee --timeout=20s")
    until(ant, "test -s /etc/cni/net.d/10-engenho.conflist")
    until(bee, "test -s /etc/cni/net.d/10-engenho.conflist")

    ranges = {n["metadata"]["name"]: ipaddress.ip_network(n["spec"]["podCIDR"]) for n in get("nodes")["items"]}
    assert set(ranges) == {"ant", "bee"} and not ranges["ant"].overlaps(ranges["bee"]), f"a range each: {ranges}"

    ant.succeed(K + "apply -f ${objects}")
    until(ant, K + "wait --for=condition=Ready pod/near pod/far pod/beside pod/native --timeout=20s")
    at = {p["metadata"]["name"]: p["status"]["podIP"] for p in get("pods")["items"]}
    assert ipaddress.ip_address(at["near"]) in ranges["ant"], f"{at} {ranges}"
    assert ipaddress.ip_address(at["far"]) in ranges["bee"], f"{at} {ranges}"
    assert at["native"] == HOST["bee"], f"a native pod is where its machine is: {at}"

    def is_seen_as_itself(by, url):
        seen = until(ant, K + f"exec {by} -- wget -T 5 -qO- {url}").strip().strip("[]").removeprefix("::ffff:")
        assert seen == at[by], f"{url} saw {seen!r}, and {by} is {at[by]!r}"

    is_seen_as_itself("near", f"http://{at['far']}:8080/cgi-bin/who")
    is_seen_as_itself("far", f"http://{at['near']}:8080/cgi-bin/who")
    until(ant, K + f"exec near -- nc -z -w 5 {at['native']} 8090")
    vip = get("service/far")["spec"]["clusterIP"]
    is_seen_as_itself("near", f"http://{vip}/cgi-bin/who")

    is_seen_as_itself("beside", f"http://{vip}/cgi-bin/who")
    until(ant, K + f"exec far -- wget -T 5 -qO- http://{vip}/cgi-bin/who")

    for by, name in [("near", "far"), ("beside", "far"), ("far", "far.default"), ("far", "far.default.svc.cluster.local")]:
        until(ant, K + f"exec {by} -- wget -T 5 -qO- http://{name}/cgi-bin/who")

    ant.succeed("ip route | grep -F 'proto 177' | grep -F " + HOST["bee"])
    ant.succeed("ip route del " + str(ranges["bee"]))
    until(ant, K + f"exec near -- wget -T 5 -qO- http://{at['far']}:8080/cgi-bin/who")
  '';
}
