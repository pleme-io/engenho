{ pkgs, module, package }:
let
  kept = "/var/lib/keeps/kept";
  seconds = "3";
  keeps = pkgs.writeShellScriptBin "keeps" ''
    trap 'sleep ${seconds}; echo all >> ${kept}; exit 0' TERM
    echo up >> /var/lib/keeps/started
    while :; do sleep 0.1; done
  '';
in
pkgs.testers.runNixOSTest {
  name = "a-service-finishes-before-engenho-ends";

  nodes.machine = {
    imports = [ module ];
    virtualisation = { memorySize = 2048; cores = 2; };
    systemd.tmpfiles.rules = [ "d /var/lib/keeps 0777 root root -" ];
    environment.etc."engenho/manifests.d/pods.yaml".text = builtins.toJSON {
      apiVersion = "v1";
      kind = "Pod";
      metadata = { name = "keeps"; namespace = "default"; };
      spec = {
        nodeName = "machine";
        restartPolicy = "Always";
        automountServiceAccountToken = false;
        volumes = [ { name = "kept"; hostPath.path = "/var/lib/keeps"; } ];
        containers = [
          {
            name = "keeps";
            image = "nix:${keeps}";
            command = [ "keeps" ];
            env = [ { name = "PATH"; value = "${pkgs.coreutils}/bin"; } ];
            volumeMounts = [ { name = "kept"; mountPath = "/var/lib/keeps"; } ];
          }
        ];
      };
    };
    services.engenho = {
      enable = true;
      inherit package;
      daemon.enable = true;
      config.runtime = {
        kubeletBackend = "native";
        nodeName = "machine";
        closureSignatures = "off";
        hostPathAllowlist = [ "/var/lib/keeps" ];
      };
    };
  };

  testScript = ''
    machine.wait_for_unit("engenho-daemon.service")
    machine.wait_until_succeeds("test -s /var/lib/keeps/started", timeout=300)
    machine.fail("test -e ${kept}")

    with subtest("the unit waits longer than engenho gives its services"):
        machine.succeed("test $(systemctl show -p TimeoutStopUSec --value engenho-daemon.service) = 45s")

    with subtest("a service that needs ${seconds} seconds to finish has them"):
        machine.succeed("systemctl stop engenho-daemon.service")
        machine.succeed("grep -qx all ${kept}")
        machine.fail("pgrep -f bin/keeps")

    with subtest("it starts again with the next engenho"):
        machine.succeed("systemctl start engenho-daemon.service")
        machine.wait_until_succeeds("test $(grep -cx up /var/lib/keeps/started) -ge 2", timeout=300)
  '';
}
