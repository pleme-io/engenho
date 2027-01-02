{ pkgs, module, package }:
let
  inherit (pkgs) lib;

  # One engenho, run twice with these words: once in a pod of another engenho,
  # once on a machine the builder made. What both answer must be the same.
  config = pkgs.writeText "engenho.yaml" (builtins.toJSON {
    runtime = {
      data_dir = "/data/engenho";
      kubeconfig_publish_path = "/data/kubeconfig";
      node_name = "tried";
      kubelet_backend = "native";
      closure_signatures = "off";
      # A pod may not enclose others, so neither does here.
      native_security = "off";
    };
    control.socket.path = "/data/run/control.sock";
  });
  runs = [ "${package}/bin/engenho" "daemon" ];

  eats = name: limit: {
    apiVersion = "v1";
    kind = "Pod";
    metadata = { inherit name; namespace = "default"; };
    spec = {
      restartPolicy = "Never";
      automountServiceAccountToken = false;
      containers = [
        {
          inherit name;
          image = "nix:${pkgs.busybox}";
          command = [ "dd" "if=/dev/zero" "of=/dev/null" "bs=64M" "count=1" ];
          resources.limits.memory = limit;
        }
      ];
    };
  };
  eaters = pkgs.writeText "eaters.json" (builtins.toJSON {
    apiVersion = "v1";
    kind = "List";
    items = [ (eats "has-room" "128Mi") (eats "has-none" "16Mi") ];
  });

  carried = pkgs.writeText "carried.json" (builtins.toJSON {
    apiVersion = "v1";
    kind = "Pod";
    metadata = {
      name = "carried";
      namespace = "default";
      annotations."kakoi.pleme.io/resources" = "divide";
    };
    spec = {
      hostUsers = false;
      automountServiceAccountToken = false;
      terminationGracePeriodSeconds = 5;
      securityContext.runAsUser = 0;
      volumes = [ { name = "data"; emptyDir = { }; } ];
      containers = [
        {
          name = "carried";
          image = "nix:${package}";
          command = runs;
          env = [
            { name = "ENGENHO_CONFIG"; value = "${config}"; }
            { name = "HOME"; value = "/data"; }
          ];
          volumeMounts = [ { name = "data"; mountPath = "/data"; } ];
          resources.limits.memory = "1Gi";
        }
      ];
    };
  });
in
pkgs.testers.runNixOSTest {
  name = "a-machine-under-test-is-a-pod-of-engenho";

  nodes.carrier = {
    imports = [ module ];
    virtualisation = { memorySize = 3072; cores = 2; diskSize = 4096; };
    boot.kernel.sysctl."vm.panic_on_oom" = lib.mkForce 0;
    environment.systemPackages = [ pkgs.kubectl ];
    system.extraDependencies = [ package config eaters pkgs.busybox pkgs.coreutils pkgs.kubectl ];
    services.engenho = {
      enable = true;
      inherit package;
      daemon.enable = true;
      config = {
        networking.nativePods = "own";
        runtime = {
          kubeletBackend = "native";
          nodeName = "carrier";
          closureSignatures = "off";
          nativeMounts = "every_pod";
          nativeSecurity = "enforce";
          nativeUsers = "1000000-1655359";
          nativeUsersEach = 65536;
        };
      };
    };
  };

  nodes.made = {
    virtualisation = { memorySize = 2048; cores = 2; diskSize = 4096; };
    boot.kernel.sysctl."vm.panic_on_oom" = lib.mkForce 0;
    environment.systemPackages = [ pkgs.kubectl ];
    system.extraDependencies = [ eaters pkgs.busybox pkgs.coreutils ];
    systemd.tmpfiles.rules = [ "d /data 0700 root root -" ];
    systemd.services.tried = {
      wantedBy = [ "multi-user.target" ];
      environment = { ENGENHO_CONFIG = "${config}"; HOME = "/data"; };
      serviceConfig = { ExecStart = lib.concatStringsSep " " runs; Restart = "always"; Delegate = "yes"; MemoryMax = "1G"; };
    };
  };

  testScript = ''
    import json

    K = "KUBECONFIG=/var/lib/engenho/kubeconfig timeout 60 kubectl "
    ASK = "${pkgs.coreutils}/bin/env KUBECONFIG=/data/kubeconfig HOME=/tmp ${pkgs.coreutils}/bin/timeout 30 ${pkgs.kubectl}/bin/kubectl "

    def unit(name):
        return "/sys/fs/cgroup" + {"carrier": carrier, "made": made}[name[0]].succeed(f"systemctl show -p ControlGroup --value {name[1]}.service").strip()

    def told(machine):
        print(carrier.execute(K + "get pods,events -A -o wide; " + K + "logs carried --tail=80")[1])
        print(machine.execute("journalctl --no-pager -n 80")[1])

    def until(machine, command):
        try:
            return machine.wait_until_succeeds(command, timeout=240)
        except Exception:
            told(machine)
            raise

    def story(machine, ask, home):
        """What one engenho answers, wherever it runs."""
        said = {}
        until(machine, ask + "wait --for=condition=Ready node/tried --timeout=20s")
        machine.succeed(ask + "create configmap kept --from-literal=a=1")
        machine.succeed(ask + "apply -f ${eaters}")
        for pod in ("has-room", "has-none"):
            until(machine, ask + f"get pod {pod} -o jsonpath='{{.status.phase}}' | grep -E 'Succeeded|Failed'")
            pod = json.loads(machine.succeed(ask + f"get pod {pod} -o json"))
            end = pod["status"]["containerStatuses"][0]["state"]["terminated"]
            said[pod["metadata"]["name"]] = (pod["status"]["phase"], end["exitCode"], end["reason"])
        uid = machine.succeed(ask + "get configmap kept -o jsonpath='{.metadata.uid}'")
        [pid] = machine.succeed(f"cat {home}/supervisor/cgroup.procs").split()
        machine.succeed(f"kill -9 {pid}")
        machine.wait_until_fails(f"grep -qx {pid} {home}/supervisor/cgroup.procs", timeout=60)
        until(machine, ask + "wait --for=condition=Ready node/tried --timeout=20s")
        said["kept"] = machine.succeed(ask + "get configmap kept -o jsonpath='{.metadata.uid}'") == uid
        until(machine, ask + "create configmap after")
        said["nodes"] = machine.succeed(ask + "get nodes -o name").split()
        return said

    start_all()
    carrier.wait_for_unit("engenho-daemon.service")
    until(carrier, K + "wait --for=condition=Ready node/carrier --timeout=20s")
    carrier.succeed(K + "apply -f ${carried}")
    until(carrier, K + "wait --for=condition=Ready pod/carried --timeout=20s")
    leaf = unit(("carrier", "engenho-daemon")) + "/workloads/default_carried_default_carried_carried"

    with subtest("both give the same answer"):
        in_a_pod = story(carrier, K + "exec carried -- " + ASK, leaf)
        on_a_machine = story(made, ASK, unit(("made", "tried")))
        assert in_a_pod == on_a_machine, f"{in_a_pod} is not {on_a_machine}"

    with subtest("and the one that is meant"):
        assert on_a_machine["has-room"][:2] == ("Succeeded", 0), on_a_machine
        assert on_a_machine["has-none"][:2] == ("Failed", 137), on_a_machine
        assert on_a_machine["kept"], on_a_machine

    with subtest("the engenho that carries it did not notice"):
        assert carrier.succeed(K + "get nodes -o name").split() == ["node/carrier"]
        assert carrier.succeed("systemctl show -p NRestarts --value engenho-daemon.service").strip() == "0"
        carrier.fail(K + "get configmap kept")
  '';
}
