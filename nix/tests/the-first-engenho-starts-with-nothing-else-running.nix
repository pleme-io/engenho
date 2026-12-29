{ pkgs, module, package }:
let
  inherit (pkgs) lib;

  page = pkgs.writeTextDir "index.html" "from the first pod";

  asked = pkgs.writeText "first.json" (builtins.toJSON {
    apiVersion = "apps/v1";
    kind = "Deployment";
    metadata = { name = "first"; namespace = "default"; };
    spec = {
      replicas = 1;
      selector.matchLabels.app = "first";
      template = {
        metadata.labels.app = "first";
        spec.containers = [{
          name = "first";
          image = "nix:${pkgs.busybox}";
          command = [ "httpd" "-f" "-p" "8080" "-h" "${page}" ];
          readinessProbe.httpGet = { path = "/"; port = 8080; };
        }];
      };
    };
  });
in
pkgs.testers.runNixOSTest {
  name = "the-first-engenho-starts-with-nothing-else-running";

  nodes.first = {
    imports = [ module ];
    virtualisation = {
      memorySize = 2048;
      cores = 2;
      vlans = [ ];
      qemu.networkingOptions = lib.mkForce [ "-nic none" ];
    };
    networking.useDHCP = false;
    environment.systemPackages = [ pkgs.kubectl pkgs.iproute2 ];
    environment.etc."first.json".source = asked;
    services.engenho = {
      enable = true;
      inherit package;
      daemon.enable = true;
      config.runtime = {
        kubeletBackend = "native";
        nodeName = "first";
        closureSignatures = "off";
        nativeMounts = "every_pod";
      };
    };
  };

  testScript = ''
    import json
    import re

    K = "KUBECONFIG=/var/lib/engenho/kubeconfig timeout 20 kubectl "

    first.wait_for_unit("engenho-daemon.service")
    links = json.loads(first.succeed("ip -j link"))
    assert [link["ifname"] for link in links] == ["lo"], f"a machine with no network: {links}"

    first.wait_until_succeeds(K + "wait --for=condition=Ready node/first --timeout=10s", timeout=180)
    first.succeed(K + "apply -f /etc/first.json")
    first.wait_until_succeeds(K + "rollout status deployment/first --timeout=10s", timeout=240)

    pods = json.loads(first.succeed(K + "get pods -l app=first -o json"))["items"]
    assert len(pods) == 1, pods
    address = pods[0]["status"]["podIP"]
    said = first.succeed(f"${pkgs.busybox}/bin/wget -q -O - http://{address}:8080/")
    assert said.strip() == "from the first pod", said

    held = first.succeed("ss -Hltnp")
    names = set(re.findall(r'\(\("([^"]+)"', held))
    assert names <= {"engenho", "httpd", "busybox"}, f"something else listens: {held}"
    assert "engenho" in names, held
  '';
}
