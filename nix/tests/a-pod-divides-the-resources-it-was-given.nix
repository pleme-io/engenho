{ pkgs, module, package }:
let
  inherit (pkgs) lib;

  # What a program does with a tree of its own: it goes into a part of it, and
  # bounds another. `hog` holds 64 MiB at once.
  divide = pkgs.writeText "divide.sh" ''
    top=/sys/fs/cgroup
    hog() { dd if=/dev/zero of=/dev/null bs=64M count=1 2>/dev/null; }
    cat /proc/self/cgroup > /own/seen
    mkdir $top/main && echo 0 > $top/main/cgroup.procs || exit 11
    echo "+memory +pids" > $top/cgroup.subtree_control || exit 12
    hog && echo fits > /own/whole || echo ended > /own/whole
    mkdir $top/small && echo 16M > $top/small/memory.max || exit 13
    ( echo 0 > $top/small/cgroup.procs; hog ) && echo fits > /own/small || echo ended > /own/small
    ( echo max > $top/memory.max ) 2>/dev/null && echo raised > /own/limit || echo kept > /own/limit
    ( echo max > $top/cgroup.max.descendants ) 2>/dev/null && echo raised > /own/parts || echo kept > /own/parts
    mkdir -p $top/deep/er && touch /own/done
    exec sleep 1000000
  '';

  pod = name: { annotations ? { }, script ? "exec sleep 1000000", spec ? { } }: {
    apiVersion = "v1";
    kind = "Pod";
    metadata = { inherit name annotations; namespace = "default"; };
    spec = {
      hostUsers = false;
      restartPolicy = "Never";
      terminationGracePeriodSeconds = 1;
      automountServiceAccountToken = false;
      securityContext.runAsUser = 0;
      volumes = [ { name = "own"; emptyDir = { }; } ];
      containers = [
        {
          inherit name;
          image = "nix:${pkgs.busybox}";
          env = [ { name = "PATH"; value = "${pkgs.busybox}/bin"; } ];
          command = [ "sh" "-c" script ];
          volumeMounts = [ { name = "own"; mountPath = "/own"; } ];
          resources.limits.memory = "128Mi";
        }
      ];
    } // spec;
  };

  asks."kakoi.pleme.io/resources" = "divide";
  pods = pkgs.writeText "pods.json" (builtins.toJSON {
    apiVersion = "v1";
    kind = "List";
    items = [
      (pod "divides" { annotations = asks; script = ". ${divide}"; })
      (pod "plain" { script = "mkdir /sys/fs/cgroup/mine && echo made > /own/mine || echo none > /own/mine; exec sleep 1000000"; })
      (pod "without" { annotations = asks; spec = { hostUsers = true; securityContext = { }; }; })
    ];
  });
in
pkgs.testers.runNixOSTest {
  name = "a-pod-divides-the-resources-it-was-given";

  nodes.host = {
    imports = [ module ];
    virtualisation = { memorySize = 2048; cores = 2; diskSize = 4096; };
    boot.kernel.sysctl."vm.panic_on_oom" = lib.mkForce 0;
    environment.systemPackages = [ pkgs.kubectl ];
    system.extraDependencies = [ pkgs.busybox divide ];
    services.engenho = {
      enable = true;
      inherit package;
      daemon.enable = true;
      config.runtime = {
        kubeletBackend = "native";
        nodeName = "host";
        closureSignatures = "off";
        nativeMounts = "every_pod";
        nativeSecurity = "enforce";
        nativeUsers = "1000000-1655359";
        nativeUsersEach = 65536;
      };
    };
  };

  testScript = ''
    K = "KUBECONFIG=/var/lib/engenho/kubeconfig timeout 30 kubectl "

    def until(command):
        try:
            return host.wait_until_succeeds(command, timeout=240)
        except Exception:
            print(host.execute("export KUBECONFIG=/var/lib/engenho/kubeconfig; kubectl get pods -o yaml; kubectl get events; for pod in divides plain; do echo == $pod; kubectl logs $pod; kubectl exec $pod -- sh -c 'head /own/*'; done; journalctl -u engenho-daemon.service --no-pager -n 60")[1])
            raise

    def said(pod, file):
        return host.succeed(K + f"exec {pod} -- cat /own/{file}").strip()

    host.start()
    host.wait_for_unit("engenho-daemon.service")
    until(K + "wait --for=condition=Ready node/host --timeout=20s")
    host.succeed(K + "apply -f ${pods}")

    unit = "/sys/fs/cgroup" + host.succeed("systemctl show -p ControlGroup --value engenho-daemon.service").strip()
    leaf = f"{unit}/workloads/default_divides_default_divides_divides"

    with subtest("it sees itself at the top, and divides what is below"):
        until(K + "exec divides -- test -e /own/done")
        assert said("divides", "seen") == "0::/"
        host.succeed(f"test -d {leaf}/small && grep -q . {leaf}/main/cgroup.procs")

    with subtest("a part is held to what the pod gave it, and the pod goes on"):
        assert said("divides", "whole") == "fits", "HARNESS: it has room for this"
        assert said("divides", "small") == "ended"

    with subtest("what it was given itself stays as it was"):
        assert said("divides", "limit") == "kept"
        assert said("divides", "parts") == "kept"
        assert host.succeed(f"cat {leaf}/memory.max").strip() == str(128 * 1024 * 1024)

    with subtest("one that asks for nothing divides nothing"):
        until(K + "exec plain -- test -e /own/mine")
        assert said("plain", "mine") == "none"

    with subtest("one that could raise its own limits is refused, and told why"):
        until(K + "get events | grep -F 'hostUsers: false on a node that gives some'")
        host.fail(f"test -e {unit}/workloads/default_without_default_without_without")

    with subtest("all it made goes with it"):
        host.succeed(K + "delete pod divides --wait=true --timeout=25s")
        host.wait_until_fails(f"test -e {leaf}", timeout=60)
        host.succeed("systemctl is-active engenho-daemon.service")
  '';
}
