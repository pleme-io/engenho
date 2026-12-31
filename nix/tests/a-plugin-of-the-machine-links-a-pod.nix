{ pkgs, module, package, inside ? "machines" }:
let
  inherit (pkgs) lib;
  parts = import ../machines-under-test.nix { inherit pkgs; };
  members = [ "ant" ];

  site = pkgs.runCommand "a-word" { } ''
    mkdir -p $out
    echo here > $out/index.html
  '';

  pod = name: {
    apiVersion = "v1";
    kind = "Pod";
    metadata = { inherit name; namespace = "default"; labels.app = name; };
    spec = parts.account inside // {
      nodeName = "ant";
      terminationGracePeriodSeconds = 1;
      automountServiceAccountToken = false;
      containers = [
        {
          inherit name;
          image = "nix:${pkgs.busybox}";
          command = [ "httpd" "-f" "-p" "8080" "-h" "${site}" ];
          readinessProbe.httpGet = { path = "/"; port = 8080; };
        }
      ];
    };
  };

  # Nobody may speak to `shut`; its address is one the plugins gave.
  shut = {
    apiVersion = "networking.k8s.io/v1";
    kind = "NetworkPolicy";
    metadata = { name = "shut"; namespace = "default"; };
    spec = { podSelector.matchLabels.app = "shut"; policyTypes = [ "Ingress" ]; };
  };

  objects = pkgs.writeText "pods.json" (builtins.toJSON {
    apiVersion = "v1";
    kind = "List";
    items = [ shut ] ++ map pod [ "one" "two" "shut" ];
  });

  configuration = pkgs.writeText "10-plugins.conflist" (builtins.toJSON {
    cniVersion = "1.0.0";
    name = "plugins";
    plugins = [
      {
        type = "bridge";
        bridge = "plugins0";
        isGateway = true;
        ipMasq = true;
        ipam = {
          type = "host-local";
          ranges = [ [ { subnet = "10.244.77.0/24"; } ] ];
          routes = [ { dst = "0.0.0.0/0"; } ];
        };
      }
    ];
  });
in
pkgs.testers.runNixOSTest {
  name = "a-plugin-of-the-machine-links-a-pod";

  imports = [ (parts.running inside { ant = { nodes, containers, ... }: {
    imports = [
      module
      (parts.memberOf { system = "one"; name = "ant"; inherit members; nodes = nodes // containers; })
    ];
    system.extraDependencies = [ pkgs.busybox pkgs.cni-plugins site ];
    services.engenho = {
      inherit package;
      config = {
        networking = {
          nativePods = "own";
          podLink = "cni";
          cniPlugins = [ "${pkgs.cni-plugins}/bin" ];
          policy = "enforce";
        };
        runtime = {
          kubeletBackend = "native";
          nativeWorkloads = "outlive";
          closureSignatures = "off";
        };
      };
    };
  }; }) ];

  testScript = ''
    import json

    K = "KUBECONFIG=/var/lib/engenho/kubeconfig timeout 30 kubectl "
    LEASES = "ls /var/lib/cni/networks/plugins | grep -c '^10[.]244[.]77[.]'"

    def until(command):
        try:
            return ant.wait_until_succeeds(command, timeout=300)
        except Exception:
            print(ant.execute("ip addr; ip route; ip netns; iptables -S; ls -R /etc/cni /var/lib/cni; journalctl -u engenho-daemon.service --no-pager -n 150")[1])
            print(ant.execute(K + "get pods -A -o yaml")[1])
            raise

    def where():
        pods = json.loads(ant.succeed(K + "get pods -o json"))["items"]
        return {p["metadata"]["name"]: p["status"].get("podIP") for p in pods}

    def asks(by, name):
        return K + f"exec {by} -- wget -T 5 -qO- http://{where()[name]}:8080/"

    ant.start()
    ant.wait_for_unit("engenho-daemon.service")
    until(K + "wait --for=condition=Ready node/ant --timeout=20s")

    with subtest("without a file that says how, a pod does not start and says why"):
        ant.succeed(K + "apply -f ${objects}")
        until(K + "get events --field-selector involvedObject.name=one -o yaml | grep 'networking.pod_link is cni'")
        ant.fail("pgrep -x httpd")
        ant.fail("ip netns list | grep engenho-")

    with subtest("the plugins of the machine give a pod its interface and its address"):
        ant.succeed("mkdir -p /etc/cni/net.d && cp ${configuration} /etc/cni/net.d/10-plugins.conflist")
        until(K + "wait --for=condition=Ready pod/one pod/two pod/shut --timeout=20s")
        at = where()
        assert all(a.startswith("10.244.77.") for a in at.values()) and len(set(at.values())) == 3, f"{at}"
        until(asks("one", "two") + " | grep here")
        until(K + "exec one -- wget -T 5 -qO- http://127.0.0.1:8080/ | grep here")
        until(K + "get node ant -o yaml | grep 'engenho.io/cni-install: Invoked'")

    with subtest("a policy holds a pod that a plugin linked, on the same bridge too"):
        ant.fail(asks("one", "shut"))

    with subtest("the network stays while engenho starts again"):
        ant.succeed("systemctl restart engenho-daemon.service")
        until(K + "wait --for=condition=Ready node/ant pod/one pod/two --timeout=20s")
        assert where() == at, f"{where()} was {at}"
        until(asks("one", "two") + " | grep here")

    with subtest("the plugins that made a link take it away, whatever the file says by then"):
        assert ant.succeed(LEASES).strip() == "3"
        ant.succeed("rm /etc/cni/net.d/10-plugins.conflist")
        ant.succeed(K + "delete pod two --wait=true --timeout=25s")
        until(f"test $({LEASES}) -eq 2")
        until("test $(ip netns list | grep -c engenho-) -eq 2")
        until(asks("shut", "one") + " | grep here")
  '';
}
