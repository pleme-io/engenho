{ pkgs, module, package, maker, chart }:
let
  page = pkgs.writeTextDir "index.html" "from an environment";

  asked = pkgs.writeText "try.json" (builtins.toJSON {
    apiVersion = "engenho.io/v1";
    kind = "Environment";
    metadata.name = "try";
    spec.contents.closures = [{
      name = "web";
      path = "${pkgs.busybox}";
      args = [ "httpd" "-f" "-p" "8080" "-h" "${page}" ];
    }];
  });
in
pkgs.testers.runNixOSTest {
  name = "the-maker-of-environments-is-a-pod-and-engenho-runs-without-it";

  nodes.host = {
    imports = [ module ];
    virtualisation = {
      memorySize = 2048;
      cores = 2;
      additionalPaths = [ maker page ];
    };
    environment.systemPackages = [ pkgs.kubectl pkgs.kubernetes-helm ];
    environment.etc."try.json".source = asked;
    services.engenho = {
      enable = true;
      inherit package;
      daemon.enable = true;
      config.runtime = {
        kubeletBackend = "native";
        nodeName = "host";
        closureSignatures = "off";
        nativeMounts = "every_pod";
      };
    };
  };

  testScript = ''
    import json

    K = "KUBECONFIG=/var/lib/engenho/kubeconfig timeout 60 kubectl "
    H = "KUBECONFIG=/var/lib/engenho/kubeconfig HOME=/root timeout 120 helm "
    MAKER = "pgrep -f '^/nix/store/[^ ]*/bin/engenho-environment'"

    def web():
        pods = json.loads(host.succeed(K + "-n env-try get pods -o json"))["items"]
        assert [pod["metadata"]["name"] for pod in pods] == ["web"], pods
        return pods[0]["metadata"]["uid"], pods[0]["status"]["podIP"]

    host.wait_for_unit("engenho-daemon.service")
    host.wait_until_succeeds(K + "wait --for=condition=Ready node/host --timeout=10s", timeout=180)

    with subtest("engenho does not know an environment"):
        host.fail(K + "get environments")
        host.succeed("grep -c 'environments.engenho.io' ${maker}/bin/engenho-environment")
        host.fail("grep -rc 'environments.engenho.io' ${package}/bin")

    with subtest("its chart brings the kind and the maker"):
        host.succeed(H + "install maker ${chart}")
        host.wait_until_succeeds(K + "rollout status deployment/maker --timeout=10s", timeout=240)
        host.wait_until_succeeds(K + "get environments", timeout=60)

    with subtest("one declaration raises a namespace"):
        host.succeed(K + "apply -f /etc/try.json")
        try:
            host.wait_until_succeeds(
                K + "get environment try -o jsonpath='{.status.state}' | grep -x ready", timeout=240
            )
        except Exception:
            print(host.execute(K + "get environments,namespaces,pods -A -o yaml")[1])
            print(host.execute(K + "logs deployment/maker; " + K + "logs --previous deployment/maker")[1])
            raise
        uid, address = web()
        said = host.succeed(f"${pkgs.busybox}/bin/wget -q -O - http://{address}:8080/")
        assert said.strip() == "from an environment", said

    with subtest("the maker goes and nothing else does"):
        host.succeed(MAKER)
        host.succeed(H + "uninstall maker")
        host.wait_until_fails(K + "get deployment/maker", timeout=60)
        host.wait_until_fails(MAKER, timeout=60)
        host.succeed("systemctl restart engenho-daemon.service")
        host.wait_until_succeeds(K + "wait --for=condition=Ready node/host --timeout=10s", timeout=180)
        assert web()[0] == uid
        said = host.succeed(f"${pkgs.busybox}/bin/wget -q -O - http://{web()[1]}:8080/")
        assert said.strip() == "from an environment", said

    with subtest("without a maker its one object still takes all of it along"):
        host.succeed(K + "delete environment try")
        host.wait_until_fails(K + "get namespace env-try", timeout=120)
  '';
}
