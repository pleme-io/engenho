{ pkgs, module, package, inside ? "machines" }:
let
  inherit (pkgs) lib;
  parts = import ../machines-under-test.nix { inherit pkgs; };
  members = [ "ant" "bee" ];

  site = pkgs.writeTextDir "index.html" "here";

  serves = port: [ "httpd" "-f" "-p" (toString port) "-h" "${site}" ];

  getent = "${pkgs.getent}/bin/getent";

  # Asks before anything else and keeps the answer.
  asksFirst = pkgs.writeShellScriptBin "asks-first" ''
    if ${pkgs.busybox}/bin/wget -T 3 -qO- "http://$1:8080/"; then echo passed; else echo shut; fi
    exec ${pkgs.busybox}/bin/sleep 1000000
  '';

  pod = name: node: labels: extra: {
    apiVersion = "v1";
    kind = "Pod";
    metadata = { inherit name; namespace = "default"; labels = { app = name; } // labels; } // (extra.metadata or { });
    spec = parts.account inside // {
      nodeName = node;
      terminationGracePeriodSeconds = 1;
      automountServiceAccountToken = false;
      containers = extra.containers or [
        {
          inherit name;
          image = "nix:${pkgs.busybox}";
          command = serves 8080;
          ports = [ { name = "web"; containerPort = 8080; } ];
        }
        { name = "second"; image = "nix:${pkgs.busybox}"; command = serves 8081; }
      ];
    };
  };

  policy = name: spec: {
    apiVersion = "networking.k8s.io/v1";
    kind = "NetworkPolicy";
    metadata = { inherit name; namespace = "default"; };
    inherit spec;
  };

  of = app: { matchLabels = { inherit app; }; };

  list = name: items: pkgs.writeText "${name}.json" (builtins.toJSON { apiVersion = "v1"; kind = "List"; inherit items; });

  files = lib.mapAttrs list {
    pods = [
      { apiVersion = "v1"; kind = "Namespace"; metadata = { name = "other"; labels.team = "other"; }; }
      (pod "server" "ant" { } { })
      (pod "friend" "ant" { role = "friend"; } { })
      (pod "stranger" "ant" { } { })
      (pod "far-friend" "bee" { role = "friend"; } { })
      (pod "far-stranger" "bee" { } { })
      (pod "guest" "bee" { } { metadata.namespace = "other"; })
      {
        apiVersion = "v1";
        kind = "Service";
        metadata = { name = "server"; namespace = "default"; };
        spec = { selector.app = "server"; ports = [ { port = 80; targetPort = 8080; } ]; };
      }
    ];
    shut = [ (policy "server" { podSelector = of "server"; policyTypes = [ "Ingress" ]; }) ];
    friends = [
      (policy "server" {
        podSelector = of "server";
        policyTypes = [ "Ingress" ];
        ingress = [
          {
            from = [ { podSelector.matchExpressions = [ { key = "role"; operator = "In"; values = [ "friend" ]; } ]; } ];
            ports = [ { port = "web"; } ];
          }
        ];
      })
    ];
    guests = [
      (policy "server" {
        podSelector = of "server";
        policyTypes = [ "Ingress" ];
        ingress = [ { from = [ { namespaceSelector.matchLabels.team = "other"; podSelector = of "guest"; } ]; } ];
      })
    ];
    leaving = [
      (policy "stranger" {
        podSelector = of "stranger";
        policyTypes = [ "Egress" ];
        egress = [ { to = [ { podSelector = of "far-friend"; } ]; } ];
      })
    ];
    names = [
      (policy "stranger" {
        podSelector = of "stranger";
        policyTypes = [ "Egress" ];
        egress = [ { to = [ { ipBlock.cidr = "169.254.20.10/32"; } ]; ports = [ { port = 53; protocol = "UDP"; } ]; } ];
      })
    ];
    mute = [ (pod "mute" "ant" { } { metadata.annotations."kakoi.pleme.io/access" = builtins.toJSON { effects = [ "clock" ]; }; }) ];
    early = [
      (policy "early" { podSelector = of "early"; policyTypes = [ "Egress" ]; })
    ];
  };

  early = address: name: node: pod name node { } {
    metadata.labels.app = "early";
    containers = [ { inherit name; image = "nix:${asksFirst}"; command = [ "asks-first" address ]; } ];
  };
  earlyPods = pkgs.writeText "early-pods.json" (builtins.toJSON {
    apiVersion = "v1";
    kind = "List";
    items = map (n: early "SERVER" "early-${toString n}" (if lib.mod n 2 == 0 then "ant" else "bee")) (lib.range 1 6);
  });
  held = pkgs.writeText "held.json" (builtins.toJSON (pod "held" "ant" { } {
    metadata.annotations."kakoi.pleme.io/network" = "enforce";
  }));
in
pkgs.testers.runNixOSTest {
  name = "what-a-network-policy-forbids-does-not-pass";

  imports = [ (parts.running inside (lib.genAttrs members (name: { nodes, containers, ... }: {
    imports = [
      module
      (parts.memberOf { system = "two"; inherit members name; nodes = nodes // containers; })
    ];
    system.extraDependencies = [ pkgs.busybox pkgs.getent asksFirst site ];
    networking.firewall.allowedTCPPorts = [ 8099 53 ];
    networking.firewall.allowedUDPPorts = [ 53 ];
    # The one resolver outside the system that both machines ask.
    networking.nameservers = [ (nodes // containers).bee.networking.primaryIPAddress ];
    services.dnsmasq = lib.mkIf (name == "bee") {
      enable = true;
      resolveLocalQueries = false;
      settings = {
        no-resolv = true;
        bind-interfaces = true;
        listen-address = (nodes // containers).bee.networking.primaryIPAddress;
        address = "/outside.test/192.0.2.7";
      };
    };
    systemd.services.of-the-machine = {
      wantedBy = [ "multi-user.target" ];
      serviceConfig.ExecStart = "${pkgs.busybox}/bin/httpd -f -p 8099 -h ${site}";
    };
    services.engenho = {
      inherit package;
      config = {
        networking = { nativePods = "own"; policy = "enforce"; };
        runtime = {
          kubeletBackend = "native";
          nativeWorkloads = "outlive";
          closureSignatures = "off";
        };
      };
    };
  }))) ];

  testScript = { nodes, containers, ... }: let all = nodes // containers; in ''
    import json

    K = "KUBECONFIG=/var/lib/engenho/kubeconfig timeout 30 kubectl "
    ANT = "${all.ant.networking.primaryIPAddress}"

    def told():
        for m in (ant, bee):
            print(m.execute("iptables -S; ip route; journalctl -u engenho-daemon.service --no-pager -n 120")[1])
        print(ant.execute(K + "get nodes,pods,netpol -A -o yaml")[1])

    def until(machine, command):
        try:
            return machine.wait_until_succeeds(command, timeout=300)
        except Exception:
            told()
            raise

    def get(what):
        return json.loads(ant.succeed(K + f"get {what} -o json"))

    def asks(by, url):
        namespace = "other" if by == "guest" else "default"
        return K + f"-n {namespace} exec {by} -c {by} -- wget -T 3 -qO- http://{url}/"

    def passes(by, url):
        until(ant, asks(by, url))

    def stops(by, url):
        ant.wait_until_fails(asks(by, url), timeout=60)
        for _ in range(3):
            status, _said = ant.execute(asks(by, url))
            if status == 0:
                told()
                raise AssertionError(f"{by} reached {url}")

    def only(who, url):
        for by in ("friend", "stranger", "far-friend", "far-stranger", "guest"):
            (passes if by in who else stops)(by, url)

    ant.start()
    ant.wait_for_unit("engenho-daemon.service")
    bee.start()
    bee.wait_for_unit("engenho-daemon.service")
    until(ant, K + "wait --for=condition=Ready node/ant node/bee --timeout=20s")
    until(ant, K + "apply -f ${files.pods}")
    until(ant, K + "wait --for=condition=Ready pod --all -A --timeout=20s")
    server = get("pod/server")["status"]["podIP"]
    far = get("pod/far-friend")["status"]["podIP"]
    everybody = ("friend", "stranger", "far-friend", "far-stranger", "guest")

    with subtest("a pod no policy selects is open"):
        only(everybody, f"{server}:8080")

    with subtest("a pod that is selected is shut, from its own machine's pods and from the others"):
        ant.succeed(K + "apply -f ${files.shut}")
        only((), f"{server}:8080")
        ant.succeed(f"curl -sf -m 5 http://{server}:8080/")

    with subtest("a policy says that it is enforced"):
        until(ant, K + "get netpol server -o yaml | grep -q 'network-policy-enforcement: Installed'")

    with subtest("what a policy allows passes, on the port it names and no other"):
        ant.succeed(K + "apply -f ${files.friends}")
        only(("friend", "far-friend"), f"{server}:8080")
        only((), f"{server}:8081")
        vip = get("service/server")["spec"]["clusterIP"]
        only(("friend", "far-friend"), vip)

    with subtest("rules that somebody empties or adds to are written again"):
        for how in (f"-F ENGENHO-IN-{server}", f"-I ENGENHO-IN-{server} -j RETURN"):
            ant.succeed(f"iptables -w {how}")
            stops("stranger", f"{server}:8080")
        ant.succeed("journalctl -u engenho-daemon.service | grep 'somebody else changed the rules'")
        passes("friend", f"{server}:8080")

    with subtest("a pod that changes what it is called is judged by its new name"):
        ant.succeed(K + "label pod far-stranger role=friend")
        passes("far-stranger", f"{server}:8080")
        ant.succeed(K + "label pod far-stranger role-")
        stops("far-stranger", f"{server}:8080")

    with subtest("a pod of another namespace is let in by both of its names"):
        ant.succeed(K + "apply -f ${files.guests}")
        only(("guest",), f"{server}:8080")
        ant.succeed(K + "label namespace other team-")
        stops("guest", f"{server}:8080")

    with subtest("the rules stay while engenho starts again"):
        ant.succeed("systemctl stop engenho-daemon.service")
        bee.fail(f"curl -sf -m 5 http://{server}:8080/")
        ant.succeed("systemctl start engenho-daemon.service")
        until(ant, K + "wait --for=condition=Ready node/ant --timeout=20s")
        stops("far-stranger", f"{server}:8080")

    with subtest("a policy that is gone holds nothing"):
        ant.succeed(K + "delete netpol server")
        only(everybody, f"{server}:8080")

    with subtest("a pod leaves only to where it may, and its own machine is no way round"):
        passes("stranger", f"{ANT}:8099")
        ant.succeed(K + "apply -f ${files.leaving}")
        stops("stranger", f"{server}:8080")
        stops("stranger", f"{ANT}:8099")
        passes("stranger", f"{far}:8080")
        passes("friend", f"{server}:8080")

    with subtest("a name outside is a way out, for the resolver of a pod and for its machine's sockets"):
        def finds(by, name):
            return K + f"exec {by} -c {by} -- sh -c '${getent} ahostsv4 {name}'"

        ant.succeed("${getent} ahostsv4 outside.test | grep 192.0.2.7")
        until(ant, finds("friend", "outside.test") + " | grep 192.0.2.7")
        until(ant, finds("friend", "server.default.svc.cluster.local"))
        ant.succeed(K + "apply -f ${files.names}")
        until(ant, finds("stranger", "server.default.svc.cluster.local"))
        ant.succeed("systemctl restart nscd.service")
        ant.succeed("${getent} ahostsv4 outside.test | grep 192.0.2.7")
        ant.wait_until_fails(finds("stranger", "outside.test"), timeout=60)
        ant.fail(finds("stranger", "outside.test"))
        ant.succeed(K + "apply -f ${files.mute}")
        until(ant, K + "wait --for=jsonpath='{.status.phase}'=Running pod/mute --timeout=20s")
        ant.fail(finds("mute", "outside.test"))

    with subtest("no pod gets a packet out before its rules are there"):
        ant.succeed(K + "apply -f ${files.early}")
        ant.succeed(f"sed 's/SERVER/{server}/' ${earlyPods} > /tmp/early.json")
        ant.succeed(K + "apply -f /tmp/early.json")
        for n in range(1, 7):
            said = until(ant, K + f"logs early-{n} | grep -E 'passed|shut'").strip()
            assert said == "shut", f"early-{n} said {said!r}"

    with subtest("a pod that asks for its network to be enforced starts here, and is shut"):
        ant.succeed(K + "apply -f ${held}")
        until(ant, K + "wait --for=condition=Ready pod/held --timeout=20s")
        at = get("pod/held")["status"]["podIP"]
        stops("friend", f"{at}:8080")
        stops("held", f"{server}:8080")

    with subtest("turned off, it is all taken away"):
        ant.succeed("iptables -S INPUT | grep ENGENHO-POLICY", "iptables -S FORWARD | grep ENGENHO-POLICY")
        ant.succeed("sed 's/^\\( *\\)policy: enforce$/\\1policy: computed/' /etc/engenho/engenho.yaml > /run/off.yaml")
        ant.succeed("grep 'policy: computed' /run/off.yaml")
        ant.succeed("mkdir -p /run/systemd/system/engenho-daemon.service.d")
        ant.succeed("printf '[Service]\\nEnvironment=ENGENHO_CONFIG=/run/off.yaml\\n' > /run/systemd/system/engenho-daemon.service.d/off.conf")
        ant.succeed("systemctl daemon-reload && systemctl restart engenho-daemon.service")
        until(ant, "iptables -S > /tmp/rules && ! grep ENGENHO /tmp/rules")
        passes("stranger", f"{server}:8080")
  '';
}
