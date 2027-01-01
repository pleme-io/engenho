{ pkgs, module, package }:
let
  # Each level is a directory in the one before: deeper than a path can name,
  # than the stack of a thread and than the open files of a process. A
  # hundred thousand, made in pieces that are put below each other: what
  # encloses a pod looks at every level above for each step it takes.
  digs = pkgs.writers.writePython3Bin "digs" { } ''
    import os
    import sys
    import time

    for root in sys.argv[1:]:
        if os.path.exists(root + "/dug"):
            continue
        with open(root + "/kept", "w") as kept:
            kept.write("mine")
        ends = []
        for piece in range(100):
            here = os.open(root, os.O_RDONLY)
            for level in range(1000):
                name = f"d{piece}" if level == 0 else "d"
                os.mkdir(name, dir_fd=here)
                below = os.open(name, os.O_RDONLY, dir_fd=here)
                os.close(here)
                here = below
            ends.append(here)
        top = os.open(root, os.O_RDONLY)
        for piece in range(1, 100):
            os.rename(f"d{piece}", "d", src_dir_fd=top, dst_dir_fd=ends[piece - 1])
        open(root + "/dug", "w").close()
    while True:
        time.sleep(60)
  '';

  # Puts a link to a directory of the host where a directory was, and back.
  swaps = pkgs.writers.writePython3Bin "swaps" { } ''
    import ctypes
    import os

    rename = ctypes.CDLL(None, use_errno=True).renameat2
    HERE, EXCHANGE = -100, 2
    os.makedirs("/data/sub", exist_ok=True)
    for n in range(300):
        open(f"/data/sub/{n}", "w").close()
    if not os.path.lexists("/data/link"):
        os.symlink("/srv/host", "/data/link")
    while True:
        if rename(HERE, b"/data/sub", HERE, b"/data/link", EXCHANGE):
            raise OSError(ctypes.get_errno(), "renameat2")
        os.sched_yield()
  '';

  claim = name: {
    apiVersion = "v1";
    kind = "PersistentVolumeClaim";
    metadata = { inherit name; namespace = "default"; };
    spec = {
      accessModes = [ "ReadWriteMany" ];
      resources.requests.storage = "1Gi";
    };
  };

  pod = { name, claimName, image, command }: {
    apiVersion = "v1";
    kind = "Pod";
    metadata = {
      inherit name;
      namespace = "default";
      annotations."engenho.pleme.io/mounts" = "private";
    };
    spec = {
      nodeName = "machine";
      restartPolicy = "Never";
      automountServiceAccountToken = false;
      terminationGracePeriodSeconds = 1;
      securityContext = { runAsUser = 1000; runAsGroup = 1000; fsGroup = 2000; };
      containers = [
        {
          name = "main";
          image = "nix:${image}";
          inherit command;
          volumeMounts = [
            { name = "data"; mountPath = "/data"; }
            { name = "scratch"; mountPath = "/scratch"; }
          ];
        }
      ];
      volumes = [
        { name = "data"; persistentVolumeClaim = { inherit claimName; }; }
        { name = "scratch"; emptyDir = { }; }
      ];
    };
  };

  snapshot = claimName: {
    apiVersion = "snapshot.storage.k8s.io/v1";
    kind = "VolumeSnapshot";
    metadata = { name = claimName; namespace = "default"; };
    spec.source.persistentVolumeClaimName = claimName;
  };

  put = name: items: pkgs.writeText name (builtins.toJSON { apiVersion = "v1"; kind = "List"; inherit items; });

  begins = put "begins.json" [
    (claim "deep")
    (claim "moving")
    (pod { name = "digs"; claimName = "deep"; image = digs; command = [ "digs" "/data" "/scratch" ]; })
    (pod { name = "swaps"; claimName = "moving"; image = swaps; command = [ "swaps" ]; })
  ];
  second = put "second.json" [
    (pod { name = "second"; claimName = "deep"; image = pkgs.coreutils; command = [ "sleep" "infinity" ]; })
  ];
  snapshots = put "snapshots.json" [ (snapshot "deep") (snapshot "moving") ];
  another = put "another.json" [ (snapshot "moving") ];
in
pkgs.testers.runNixOSTest {
  name = "a-tree-of-any-depth-ends-no-engenho";

  nodes.machine = {
    imports = [ module ];
    networking.hostName = "machine";
    virtualisation = { memorySize = 2048; cores = 2; diskSize = 8192; additionalPaths = [ digs swaps pkgs.coreutils ]; };
    environment.systemPackages = [ pkgs.kubectl ];
    nix.settings.substituters = pkgs.lib.mkForce [ ];
    # With few open files a recursion ends at them, before the stack does.
    systemd.services.engenho-daemon.serviceConfig.LimitNOFILE = 1048576;
    services.engenho = {
      enable = true;
      inherit package;
      daemon.enable = true;
      config.runtime = {
        kubeletBackend = "native";
        nodeName = "machine";
        closureSignatures = "off";
        nativeMounts = "per_pod";
      };
    };
  };

  testScript = ''
    import json

    K = "KUBECONFIG=/var/lib/engenho/kubeconfig kubectl "
    OWN = "/var/lib/engenho"
    DUG = f"(ls -d {OWN}/local-path/*_deep/dug {OWN}/volumes/*/empty-scratch/dug || true) 2>/dev/null | wc -l"

    machine.wait_for_unit("engenho-daemon.service")
    machine.succeed("mkdir -p /srv/host && cd /srv/host && touch $(seq 1000 1300)")
    machine.wait_until_succeeds(K + "get storageclass -o name | grep -q .", timeout=300)
    machine.wait_until_succeeds(K + "create -f ${begins}", timeout=60)

    ended = {}


    def alive(after):
        """Whether the daemon lived through it; it is started again."""
        n = int(machine.succeed("systemctl show -P NRestarts engenho-daemon").strip())
        ended[after] = n - sum(ended.values())
        print("the daemon ended", ended[after], "times after", after)
        machine.wait_until_succeeds(K + "get --raw /readyz", timeout=300)


    try:
        machine.wait_until_succeeds(f"[ $( {DUG} ) = 2 ]", timeout=600)
    except Exception:
        print(machine.execute(K + "get pods,pvc; " + K + "describe pods")[1])
        print(machine.execute(f"ls -la {OWN}/local-path/* {OWN}/volumes/*/*; ps aux | grep digs")[1])
        raise
    alive("the pod dug")
    # Whoever runs the pod's own file is its account, in a copy too.
    machine.succeed(f"for v in {OWN}/local-path/*_moving; do install -o 1000 -g 1000 -m 6755 /dev/null $v/run; done")

    machine.succeed(K + "create -f ${second}")
    machine.sleep(60)
    alive("a second container of the volume")
    print(machine.execute(K + "get events | grep pod/second")[1])

    machine.succeed(K + "create -f ${snapshots}")
    machine.sleep(40)
    alive("a snapshot of the volume")
    print(machine.execute(K + "get volumesnapshots -o yaml")[1])

    machine.succeed(K + "delete pod digs second --wait=false")
    machine.sleep(60)
    alive("the end of the pods")
    machine.execute(K + "delete pvc deep --wait=false")
    machine.sleep(60)
    alive("the end of the volume")
    print(ended)
    assert not sum(ended.values()), ended

    seen = json.loads(machine.succeed(K + "get volumesnapshots -o json"))["items"]
    said = {s["metadata"]["name"]: s.get("status", {}) for s in seen}
    assert "deeper than" in said["deep"]["error"]["message"], said
    assert not said["deep"]["readyToUse"], said

    machine.wait_until_succeeds(f"[ $( {DUG} ) = 0 ]", timeout=600)
    machine.wait_until_fails(K + "get pod digs", timeout=300)
    left = machine.succeed(f"ls {OWN}/local-path; ls {OWN}/volumes")
    print("what is left:", left)
    assert "_deep" not in left and "digs" not in left, left

    # The copy of the volume whose directory was a link half of the time.
    machine.succeed("test $(ls /srv/host | wc -l) = 301")
    copy = f"{OWN}/snapshots/default_moving"


    def taken():
        """What became of the snapshot, and that nothing of the host is in it."""
        for _ in range(60):
            status = json.loads(machine.succeed(K + "get volumesnapshot moving -o json")).get("status", {})
            if status.get("readyToUse") or "error" in status:
                break
            machine.sleep(2)
        files = machine.succeed(f"(find {copy} -type f -name '1[0-3][0-9][0-9]' || true) | wc -l").strip()
        print("snapshot", status, "files of the host", files)
        assert files == "0", "files of the host are in the copy"
        if status.get("readyToUse"):
            whose = machine.succeed(f"stat -c '%u %g %a' {copy}/run").strip()
            assert whose == "1000 1000 6755", whose
            as_root = machine.succeed(f"find {copy} -perm /6000 -type f -user root | wc -l").strip()
            assert as_root == "0", "a file of the pod is run as root in the copy"
        return status


    def again():
        machine.succeed(K + "delete volumesnapshot moving", f"rm -rf {copy}")
        machine.succeed(K + "create -f ${another}")


    # While it never stops: taken, or refused by the name that does it.
    for _ in range(6):
        status = taken()
        assert status.get("readyToUse") or "something else each" in status["error"]["message"], status
        again()
    # It stops, and the next one is taken.
    machine.succeed(K + "delete pod swaps")
    machine.wait_until_fails("pgrep -f '[b]in/swaps'", timeout=120)
    taken()
    again()
    assert taken()["readyToUse"]
    machine.succeed(f"[ $(find {copy} -type f | wc -l) = 301 ]")
    machine.succeed("systemctl is-active engenho-daemon")
  '';
}
