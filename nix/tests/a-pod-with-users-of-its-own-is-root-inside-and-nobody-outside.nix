{ pkgs, module, package, inside ? "machines" }:
let
  inherit (pkgs) lib;
  parts = import ../machines-under-test.nix { inherit pkgs; };

  # A container inside a build knows 65536 ids, so all of them come from there.
  each = 10000;
  first = 30000;

  pod = name: spec: {
    apiVersion = "v1";
    kind = "Pod";
    metadata = { inherit name; namespace = "default"; };
    spec = {
      hostUsers = false;
      terminationGracePeriodSeconds = 1;
      automountServiceAccountToken = false;
      securityContext.runAsUser = 0;
      volumes = [ { name = "own"; emptyDir = { }; } ];
      containers = [
        {
          inherit name;
          image = "nix:${pkgs.busybox}";
          env = [ { name = "PATH"; value = "${pkgs.busybox}/bin"; } ];
          command = [ "sh" "-c" "id -u > /own/id && cat /proc/self/uid_map > /own/map && exec sleep 1000000" ];
          volumeMounts = [ { name = "own"; mountPath = "/own"; } ];
        }
      ];
    } // spec;
  };

  list = name: items: pkgs.writeText name (builtins.toJSON { apiVersion = "v1"; kind = "List"; inherit items; });
in
pkgs.testers.runNixOSTest {
  name = "a-pod-with-users-of-its-own-is-root-inside-and-nobody-outside";

  imports = [ (parts.running inside {
    host = {
      imports = [ module ];
      environment.systemPackages = [ pkgs.kubectl ];
      system.extraDependencies = [ pkgs.busybox ];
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
          nativeAccounts = "10000-29999";
          nativeUsers = "${toString first}-49999";
          nativeUsersEach = each;
        };
      };
    };
  }) ];

  testScript = ''
    import json

    K = "KUBECONFIG=/var/lib/engenho/kubeconfig timeout 30 kubectl "
    FIRST, EACH = ${toString first}, ${toString each}

    def told():
        print(host.execute("export KUBECONFIG=/var/lib/engenho/kubeconfig; kubectl get pods -o yaml; kubectl get events; for pod in own usual past; do echo == $pod; kubectl logs $pod; done; journalctl -u engenho-daemon.service --no-pager -n 60")[1])

    def until(command):
        try:
            return host.wait_until_succeeds(command, timeout=240)
        except Exception:
            told()
            raise

    def events(name):
        said = json.loads(host.succeed(K + "get events -o json"))["items"]
        return [e["message"] for e in said if e["involvedObject"]["name"] == name]

    def inside(name, command):
        failed, said = host.execute(K + f"exec {name} -- sh -c '{command}'")
        if failed:
            told()
        assert not failed, said
        return said.strip()

    def main_of(name):
        return host.succeed("pgrep -x sleep").split()

    host.start()
    host.wait_for_unit("engenho-daemon.service")
    until(K + "wait --for=condition=Ready node/host --timeout=20s")
    host.succeed("install -m 600 /dev/null /etc/of-the-host-alone && echo theirs > /etc/of-the-host-alone")

    host.succeed(K + "apply -f ${list "pods.json" [ (pod "own" { }) ]}")
    until(K + "wait --for=condition=Ready pod/own --timeout=20s")

    with subtest("it is root inside, and another outside"):
        assert inside("own", "cat /own/id") == "0"
        zero, outside, count = map(int, inside("own", "cat /own/map").split())
        assert (zero, count) == (0, EACH) and outside in (FIRST, FIRST + EACH), outside
        [pid] = main_of("own")
        assert host.succeed(f"stat -c %u /proc/{pid}").strip() == str(outside)

    with subtest("what it is given is its own, and what it writes is that other's"):
        assert inside("own", "touch /own/new && stat -c %u:%g /own /own/new").split() == ["0:0", "0:0"]
        there = host.succeed(f"stat -c %u:%g /proc/{pid}/root/own/new").strip()
        assert there == f"{outside}:{outside}", there

    with subtest("it is nobody to what is the host's"):
        host.fail(K + "exec own -- cat /etc/of-the-host-alone")
        assert inside("own", "stat -c %u /etc/of-the-host-alone") == "65534"
        assert inside("own", "grep CapEff /proc/self/status").split()[1].strip("0") == ""

    with subtest("a command run in it is the same root"):
        assert inside("own", "id -u; cat /proc/self/uid_map").split() == ["0", "0", str(outside), str(EACH)]

    with subtest("no event says that it got less than it asked"):
        assert not [m for m in events("own") if "hostUsers" in m], events("own")

    with subtest("one that is no root gets an id of its own, and an id past them is refused"):
        host.succeed(K + "apply -f ${list "more.json" [
          (pod "usual" { securityContext = { }; })
          (pod "past" { securityContext.runAsUser = each; })
        ]}")
        until(K + "wait --for=condition=Ready pod/usual --timeout=20s")
        assert inside("usual", "id -u") == str(EACH - 1)
        until(K + f"get events -o json | grep -F 'runAsUser {EACH} is past the {EACH} users'")

    with subtest("the pods of one namespace have the same ones, before and after a start"):
        assert inside("usual", "cat /proc/self/uid_map").split()[1] == str(outside)
        host.succeed(K + "delete pod own --wait=true --timeout=25s")
        host.succeed(K + "apply -f ${list "again.json" [ (pod "own" { }) ]}")
        until(K + "wait --for=condition=Ready pod/own --timeout=20s")
        assert inside("own", "cat /own/map").split()[1] == str(outside)
  '';
}
