{ pkgs, module, package }:
let
  inherit (pkgs) lib;

  pods = builtins.toJSON {
    apiVersion = "v1";
    kind = "Pod";
    metadata = { name = "keeper"; namespace = "default"; };
    spec = {
      nodeName = "outlive";
      restartPolicy = "Always";
      automountServiceAccountToken = false;
      containers = [
        {
          name = "keeper";
          image = "nix:${pkgs.coreutils}";
          command = [ "sleep" "infinity" ];
          resources.limits.memory = "64Mi";
        }
      ];
    };
  };

  # It names a ConfigMap that goes away while it runs.
  reader = pkgs.writeText "reader.json" (builtins.toJSON {
    apiVersion = "v1";
    kind = "Pod";
    metadata = { name = "reader"; namespace = "default"; };
    spec = {
      nodeName = "outlive";
      automountServiceAccountToken = false;
      volumes = [ { name = "settings"; configMap.name = "settings"; } ];
      containers = [
        { name = "reader"; image = "nix:${pkgs.coreutils}"; command = [ "sleep" "4242" ]; }
      ];
    };
  });
in
pkgs.testers.runNixOSTest {
  name = "engenho-native-outlive";

  nodes.outlive = {
    imports = [ module ];
    networking.hostName = "outlive";
    virtualisation = { memorySize = 2048; cores = 2; };
    environment.systemPackages = [ pkgs.procps pkgs.kubectl ];
    environment.etc."engenho/manifests.d/pods.yaml".text = pods;
    services.engenho = {
      enable = true;
      inherit package;
      daemon.enable = true;
      config.runtime = {
        kubeletBackend = "native";
        nativeWorkloads = "outlive";
        nodeName = "outlive";
        closureSignatures = "off";
      };
    };
  };

  testScript = ''
    import json

    state = "/var/lib/engenho/pods/native"
    leaf = "default_keeper_default_keeper_keeper"
    SLEEP = "pgrep -f '^/nix/store/[^ ]*/bin/sleep infinity$'"

    def keeper():
        return outlive.succeed(SLEEP).strip()

    def born(pid):
        return outlive.succeed(f"cut -d' ' -f22 /proc/{pid}/stat").strip()

    def main_pid():
        return outlive.succeed("systemctl show -p MainPID --value engenho-daemon.service").strip()

    def claims():
        return int(outlive.succeed("journalctl -u engenho-daemon.service --no-pager | grep -cF 'claimed by its pod' || true").strip())

    outlive.wait_for_unit("engenho-daemon.service")
    outlive.succeed("test \"$(systemctl show -p KillMode --value engenho-daemon.service)\" = process")
    unit = "/sys/fs/cgroup" + outlive.succeed("systemctl show -p ControlGroup --value engenho-daemon.service").strip()
    home = "/sys/fs/cgroup" + outlive.succeed("systemctl show -p ControlGroup --value engenho-workloads.service").strip()
    outlive.wait_until_succeeds(SLEEP, timeout=300)
    pid = keeper()
    start = born(pid)
    outlive.succeed(f"grep -qx {pid} {home}/workloads/{leaf}/cgroup.procs")

    def enclosed(pid):
        status = outlive.succeed(f"cat /proc/{pid}/status")
        assert "\nNoNewPrivs:\t1\n" in status, "no_new_privs holds"
        assert "\nSeccomp:\t2\n" in status, "the filter holds"
        assert "\nCapEff:\t0000000000000000\n" in status, "no capability is kept"
        uid = json.loads(outlive.succeed(f"cat {state}/{leaf}.json"))["verdict"]["uid"]
        assert uid != 0 and f"\nUid:\t{uid}\t" in status, "the account of its verdict, and not root"
        namespace = outlive.succeed(f"readlink /proc/{pid}/ns/mnt").strip()
        assert namespace != outlive.succeed("readlink /proc/1/ns/mnt").strip(), "its own mounts"
        return namespace

    namespace = enclosed(pid)
    outlive.succeed(f"test \"$(stat -c %a {state})\" = 700")
    outlive.succeed(f"test \"$(stat -c %a {state}/{leaf}.json)\" = 600")

    first = main_pid()
    outlive.succeed("systemctl restart engenho-daemon.service")
    outlive.wait_for_unit("engenho-daemon.service")
    outlive.wait_until_succeeds("journalctl -u engenho-daemon.service --no-pager | grep -F 'claimed by its pod'", timeout=300)
    assert main_pid() != first, "the daemon restarted"
    assert keeper() == pid, "the workload kept its pid across a restart"
    assert born(pid) == start, "the same process, not a reused pid"
    outlive.succeed(f"grep -qx {main_pid()} {unit}/supervisor/cgroup.procs")

    before = claims()
    second = main_pid()
    outlive.succeed(f"kill -9 {second}")
    outlive.wait_until_succeeds(f"test \"$(systemctl show -p MainPID --value engenho-daemon.service)\" != {second} && test \"$(systemctl show -p MainPID --value engenho-daemon.service)\" != 0", timeout=120)
    outlive.wait_until_succeeds(f"test $(journalctl -u engenho-daemon.service --no-pager | grep -cF 'claimed by its pod') -gt {before}", timeout=300)
    assert keeper() == pid, "the workload kept its pid across a crash"
    assert born(pid) == start

    outlive.succeed("systemctl stop engenho-daemon.service")
    outlive.succeed(f"kill -0 {pid}")
    outlive.succeed("systemctl reset-failed engenho-daemon.service || true")
    outlive.succeed("systemctl start engenho-daemon.service")
    outlive.wait_for_unit("engenho-daemon.service")
    outlive.wait_until_succeeds(f"test $(journalctl -u engenho-daemon.service --no-pager | grep -cF 'claimed by its pod') -gt {before + 1}", timeout=300)
    assert keeper() == pid, "the workload kept its pid across a stop and a start"
    assert enclosed(pid) == namespace, "the same enclosure"

    K = "KUBECONFIG=/var/lib/engenho/kubeconfig timeout 60 kubectl "
    READS = "pgrep -f '^/nix/store/[^ ]*/bin/sleep 4242$'"

    def reader():
        return json.loads(outlive.succeed(K + "get pod reader -o json"))["status"]

    outlive.succeed(K + "create configmap settings --from-literal=a=b")
    outlive.succeed(K + "apply -f ${reader}")
    outlive.wait_until_succeeds(K + "wait --for=condition=Ready pod/reader --timeout=20s", timeout=300)
    reads = outlive.succeed(READS).strip()
    began = born(reads)
    before = reader()
    outlive.succeed(K + "delete configmap settings")
    outlive.succeed("systemctl restart engenho-daemon.service")
    outlive.wait_for_unit("engenho-daemon.service")
    outlive.wait_until_succeeds("journalctl -u engenho-daemon.service --no-pager | grep -F 'reader runs and goes on'", timeout=300)
    for _ in range(10):
        now = reader()
        assert now["phase"] == "Running", now
        assert now["containerStatuses"][0]["ready"], now
        assert now["containerStatuses"][0]["containerID"] == before["containerStatuses"][0]["containerID"], now
        outlive.succeed("sleep 1")
    assert outlive.succeed(READS).strip() == reads and born(reads) == began, "the same process"
    outlive.succeed(K + "delete pod reader --wait=false")
    outlive.wait_until_fails(READS, timeout=120)
  '';
}
