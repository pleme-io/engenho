{ pkgs, module, package, maker, chart, inside }:
let
  inherit (pkgs) lib;
  page = name: pkgs.writeTextDir "index.html" name;
in
rec {
  asks = [ "sleep" "1000000" ];

  # An environment that shows a page of its own and has a pod to ask from.
  environment = name: spec: {
    apiVersion = "engenho.io/v1";
    kind = "Environment";
    metadata = { inherit name; };
    spec = {
      contents.closures = [
        { name = "web"; path = "${pkgs.busybox}"; args = [ "httpd" "-f" "-p" "8080" "-h" "${page name}" ]; }
        { name = "asks"; path = "${pkgs.busybox}"; args = asks; }
      ];
    } // spec;
  };

  # A pod that is in no environment.
  passer = {
    apiVersion = "v1";
    kind = "Pod";
    metadata = { name = "passer"; namespace = "default"; };
    spec.containers = [ { name = "asks"; image = "nix:${pkgs.busybox}"; args = asks; } ];
  };

  list = name: items: pkgs.writeText "${name}.json" (builtins.toJSON { apiVersion = "v1"; kind = "List"; inherit items; });

  service = pkgs.writeText "service.json" (builtins.toJSON {
    apiVersion = "v1";
    kind = "Service";
    metadata.name = "web";
    spec = { selector.app = "web"; ports = [ { port = 80; targetPort = 8080; } ]; };
  });

  # A machine that is alone and holds its pods to the policies.
  host = names: { config, ... }: {
    imports = [ module ];
    networking.firewall.enable = false;
    environment.systemPackages = [ pkgs.kubectl pkgs.kubernetes-helm pkgs.iptables ];
    system.extraDependencies = [ maker pkgs.busybox pkgs.getent ] ++ map page names;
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

  # What every script starts with; it ends with the maker at work.
  script = ''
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

    def refused(command, at=None):
        at = at or host
        at.wait_until_fails(command, timeout=60)
        for _ in range(3):
            status, said = at.execute(command)
            if status == 0:
                told()
                raise AssertionError(f"{command} was answered: {said}")

    def get(space, what):
        return json.loads(host.succeed(K + f"-n {space} get {what} -o json"))

    # A machine under test has no world, and an airgapped environment says so.
    def stands(name):
        until(K + f"get environment {name} -o jsonpath='{{.status.step}}' | grep -xE 'all it holds is ready(, and no try of .* could have succeeded)?'")
        host.succeed(K + f"-n env-{name} label pod web app=web")
        host.succeed(K + f"-n env-{name} apply -f ${service}")

    host.wait_for_unit("engenho-daemon.service")
    until(K + "wait --for=condition=Ready node/host --timeout=10s")
    host.succeed(H + "install maker ${chart}")
    until(K + "rollout status deployment/maker --timeout=10s")
    until(K + "get environments")
  '';
}
