{ pkgs, module, package, maker, chart, inside ? "machines" }:
let
  inherit (pkgs) lib;
  parts = import ../machines-under-test.nix { inherit pkgs; };
  getent = "${pkgs.getent}/bin/getent";
  page = name: pkgs.writeTextDir "index.html" name;
  names = [ "one" "two" ];
  every = names ++ [ "three" ];

  environment = name: {
    apiVersion = "engenho.io/v1";
    kind = "Environment";
    metadata = { inherit name; };
    spec.contents.closures = [
      { name = "web"; path = "${pkgs.busybox}"; args = [ "httpd" "-f" "-p" "8080" "-h" "${page name}" ]; }
      { name = "asks"; path = "${pkgs.busybox}"; args = [ "sleep" "1000000" ]; }
    ];
  };

  passer = {
    apiVersion = "v1";
    kind = "Pod";
    metadata = { name = "passer"; namespace = "default"; };
    spec.containers = [ { name = "asks"; image = "nix:${pkgs.busybox}"; args = [ "sleep" "1000000" ]; } ];
  };

  list = name: items: pkgs.writeText "${name}.json" (builtins.toJSON { apiVersion = "v1"; kind = "List"; inherit items; });
  environments = list "environments" (map environment names ++ [ passer ]);
  open = list "open" [ (environment "three") ];
  service = pkgs.writeText "service.json" (builtins.toJSON {
    apiVersion = "v1";
    kind = "Service";
    metadata.name = "web";
    spec = { selector.app = "web"; ports = [ { port = 80; targetPort = 8080; } ]; };
  });
in
pkgs.testers.runNixOSTest {
  name = "a-second-environment-on-one-host-meets-nothing-of-the-first";

  imports = [ (parts.running inside {
    host = { config, ... }: {
      imports = [ module ];
      networking.firewall.enable = false;
      environment.systemPackages = [ pkgs.kubectl pkgs.kubernetes-helm pkgs.iptables ];
      system.extraDependencies = [ maker pkgs.busybox pkgs.getent ] ++ map page every;
      services.engenho = {
        enable = true;
        inherit package;
        daemon.enable = true;
        config = {
          networking = { nativePods = "own"; policy = "enforce"; };
          runtime = {
            kubeletBackend = "native";
            nodeName = "host";
            advertiseAddress = config.networking.primaryIPAddress;
            closureSignatures = "off";
            nativeMounts = "every_pod";
            nativeSecurity = "enforce";
          } // lib.optionalAttrs (inside == "containers") { nativeAccounts = "10000-59999"; };
        };
      };
    };
  }) ];

  testScript = { nodes, containers, ... }: ''
    import json

    K = "KUBECONFIG=/var/lib/engenho/kubeconfig timeout 60 kubectl "
    H = "KUBECONFIG=/var/lib/engenho/kubeconfig HOME=/root timeout 120 helm "

    def told():
        print(host.execute(K + "get environments,namespaces,pods,netpol,svc,endpoints -A -o yaml")[1])
        print(host.execute(K + "logs deployment/maker; iptables -S; journalctl -u engenho-daemon.service --no-pager -n 150")[1])

    def until(command, timeout=240):
        try:
            return host.wait_until_succeeds(command, timeout=timeout)
        except Exception:
            told()
            raise

    def by(space, command):
        pod = "passer" if space == "default" else "asks"
        return K + f"-n {space} exec {pod} -c asks -- {command}"

    def page(space, at):
        return by(space, f"wget -T 3 -qO- http://{at}/")

    def refused(command):
        host.wait_until_fails(command, timeout=60)
        for _ in range(3):
            status, said = host.execute(command)
            if status == 0:
                told()
                raise AssertionError(f"{command} was answered: {said}")

    def get(space, what):
        return json.loads(host.succeed(K + f"-n {space} get {what} -o json"))

    host.wait_for_unit("engenho-daemon.service")
    until(K + "wait --for=condition=Ready node/host --timeout=10s")
    host.succeed(H + "install maker ${chart}")
    until(K + "rollout status deployment/maker --timeout=10s")
    until(K + "get environments")
    until(K + "apply -f ${environments}")
    for name in ("one", "two"):
        until(K + f"get environment {name} -o jsonpath='{{.status.step}}' | grep -x 'all it holds is ready'")
        host.succeed(K + f"-n env-{name} label pod web app=web")
        host.succeed(K + f"-n env-{name} apply -f ${service}")
    until(K + "wait --for=condition=Ready pod/passer --timeout=10s")
    at = {name: get(f"env-{name}", "pod/web")["status"]["podIP"] for name in ("one", "two")}
    API = "${(nodes // containers).host.networking.primaryIPAddress}:6443"

    with subtest("each reaches its own"):
        for name in ("one", "two"):
            assert until(page(f"env-{name}", f"{at[name]}:8080")).strip() == name
            assert until(page(f"env-{name}", "web")).strip() == name
            assert host.succeed(f"curl -sf -m 5 http://{at[name]}:8080/").strip() == name

    with subtest("not its pods"):
        vip = get("env-one", "service/web")["spec"]["clusterIP"]
        for space in ("env-two", "default"):
            refused(page(space, f"{at['one']}:8080"))
            refused(page(space, vip))
        refused(page("env-one", f"{at['two']}:8080"))

    with subtest("not its names"):
        def finds(space, name):
            return by(space, f"${getent} ahostsv4 {name}")

        until(finds("default", "web.env-one.svc.cluster.local"))
        until(finds("env-two", "web.env-two.svc.cluster.local"))
        refused(finds("env-two", "web.env-one.svc.cluster.local"))
        refused(finds("env-one", "web.env-two.svc.cluster.local"))

    with subtest("not its store"):
        host.succeed(by("env-one", "sh -c 'echo mine > /tmp/kept'"))
        refused(by("env-two", "cat /tmp/kept"))
        refused(by("env-two", "ls /var/lib/engenho"))
        host.succeed(K + "-n env-one create secret generic kept --from-literal=a=mine")
        assert get("env-one", "secret/kept")["data"]["a"]
        host.succeed(f"nc -z -w 3 {API.replace(':', ' ')}")
        refused(by("env-two", f"nc -z -w 3 {API.replace(':', ' ')}"))
        token = host.succeed(K + "-n env-two create token default").strip()
        asked = f"kubectl --kubeconfig /dev/null --server https://{API} --insecure-skip-tls-verify --token {token}"
        host.fail(f"{asked} -n env-one get secret kept")
        said = host.execute(f"{asked} -n env-one get secret kept 2>&1")[1]
        assert "orbidden" in said, said

    with subtest("the first goes and the second does not notice"):
        uid = get("env-two", "pod/web")["metadata"]["uid"]
        host.succeed(K + "delete environment one --timeout=60s")
        host.wait_until_fails(K + "get namespace env-one", timeout=120)
        assert get("env-two", "pod/web")["metadata"]["uid"] == uid
        assert host.succeed(page("env-two", "web")).strip() == "two"

    with subtest("an environment that is left open is as any other namespace"):
        host.succeed(H + "upgrade maker ${chart} --set edge=open")
        until(K + "rollout status deployment/maker --timeout=10s")
        until(K + "get pods -l app=maker -o jsonpath='{.items[*].spec.containers[0].command}' | grep open")
        host.succeed(K + "apply -f ${open}")
        until(K + "get environment three -o jsonpath='{.status.step}' | grep -x 'all it holds is ready'")
        host.succeed(K + "-n env-three label pod web app=web")
        host.succeed(K + "-n env-three apply -f ${service}")
        assert until(page("default", "web.env-three.svc.cluster.local")).strip() == "three"
        assert not get("env-three", "networkpolicies")["items"]

    with subtest("a pod sees its account under a path that is hidden from it, and nothing beside it"):
        host.succeed("mkdir -p /run/secrets && echo of-the-host > /run/secrets/theirs && chmod 755 /run/secrets && chmod 644 /run/secrets/theirs")
        host.succeed(K + "-n env-three delete pod asks --wait=true --timeout=30s")
        until(K + "-n env-three wait --for=condition=Ready pod/asks --timeout=10s")
        SA = "/run/secrets/kubernetes.io/serviceaccount"
        for at_path in (SA, "/var" + SA):
            host.succeed(by("env-three", f"cat {at_path}/token"))
        assert host.succeed(by("env-three", "ls /run/secrets")).split() == ["kubernetes.io"]
        refused(by("env-three", "touch /run/secrets/mine"))
  '';
}
