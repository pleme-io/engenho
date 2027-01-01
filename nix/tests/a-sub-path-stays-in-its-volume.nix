{ pkgs, module, package }:
let
  inherit (pkgs) lib;
  parts = import ../machines-under-test.nix { inherit pkgs; };

  readers = map (n: "reader-${toString n}") (lib.range 1 24);
  hosted = map (n: "hosted-${toString n}") (lib.range 1 24);

  onTheHost = path: name: lib.recursiveUpdate (reader name) {
    spec.volumes = [ { name = "data"; hostPath = { inherit path; }; } ];
    spec.containers = [ (builtins.head (reader name).spec.containers // {
      volumeMounts = [ { name = "data"; mountPath = "/at"; } ];
    }) ];
  };

  reader = name: {
    apiVersion = "v1";
    kind = "Pod";
    metadata = { inherit name; namespace = "default"; };
    spec = {
      nodeName = "machine";
      restartPolicy = "Never";
      terminationGracePeriodSeconds = 1;
      automountServiceAccountToken = false;
      containers = [
        {
          name = "reader";
          image = "docker.io/library/conformance:1";
          imagePullPolicy = "Never";
          command = [ "/bin/sh" "-c" "cat /at/whose; exec sleep 3600" ];
          volumeMounts = [ { name = "data"; mountPath = "/at"; subPath = "sub"; } ];
        }
      ];
      volumes = [ { name = "data"; persistentVolumeClaim.claimName = "data"; } ];
    };
  };

  volume = [
    {
      apiVersion = "v1";
      kind = "PersistentVolume";
      metadata.name = "data";
      spec = {
        capacity.storage = "1Gi";
        accessModes = [ "ReadWriteMany" ];
        storageClassName = "";
        hostPath.path = "/srv/volume";
      };
    }
    {
      apiVersion = "v1";
      kind = "PersistentVolumeClaim";
      metadata = { name = "data"; namespace = "default"; };
      spec = {
        accessModes = [ "ReadWriteMany" ];
        storageClassName = "";
        volumeName = "data";
        resources.requests.storage = "1Gi";
      };
    }
  ];

  manifests = pkgs.writeText "pods.json" (builtins.toJSON {
    apiVersion = "v1";
    kind = "List";
    items = volume ++ map reader readers ++ map (onTheHost "/srv/volume/sub") hosted
      ++ [ (onTheHost "/srv/volume/tree/in" "below") (onTheHost "/srv/volume/tree" "whole") ];
  });

  # What a pod that writes the volume can do, without the wait for one.
  swaps = pkgs.writers.writePython3 "swaps" { } ''
    import ctypes
    import os

    rename = ctypes.CDLL(None, use_errno=True).renameat2
    HERE, EXCHANGE = -100, 2
    while True:
        if rename(HERE, b"/srv/volume/sub", HERE, b"/srv/volume/link", EXCHANGE):
            raise OSError(ctypes.get_errno(), "renameat2")
        os.sched_yield()
  '';
in
pkgs.testers.runNixOSTest {
  name = "a-sub-path-stays-in-its-volume";

  nodes.machine = {
    imports = [ module parts.containerd ];
    networking.hostName = "machine";
    virtualisation = { memorySize = 3072; cores = 2; diskSize = 4096; };
    environment.systemPackages = [ pkgs.kubectl ];
    environment.etc."cni/net.d/10-pods.conflist".text = builtins.toJSON {
      cniVersion = "1.0.0";
      name = "pods";
      plugins = [
        {
          type = "bridge";
          bridge = "cni0";
          isGateway = true;
          ipam = { type = "host-local"; ranges = [ [ { subnet = "10.88.0.0/16"; } ] ]; };
        }
      ];
    };
    systemd.services.swaps = {
      serviceConfig.ExecStart = swaps;
    };
    services.engenho = {
      enable = true;
      inherit package;
      daemon.enable = true;
      config.runtime = { kubeletBackend = "cri"; nodeName = "machine"; hostPathAllowlist = [ "/srv/volume" ]; };
    };
  };

  testScript = ''
    import json

    K = "KUBECONFIG=/var/lib/engenho/kubeconfig kubectl "

    machine.wait_for_unit("engenho-daemon.service")
    machine.succeed(
        "mkdir -p /srv/volume/sub /srv/host",
        "echo mine > /srv/volume/sub/whose",
        "echo host > /srv/host/whose",
        "ln -s /srv/host /srv/volume/link",
        "mkdir -p /srv/volume/tree/in",
        "echo tree > /srv/volume/tree/whose",
        "mount -t tmpfs in /srv/volume/tree/in",
        "echo below > /srv/volume/tree/in/whose",
        "systemctl start swaps",
    )
    machine.wait_until_succeeds(K + "get namespace default", timeout=300)
    machine.succeed(K + "create -f ${manifests}")

    def phases():
        pods = json.loads(machine.succeed(K + "get pods -o json"))["items"]
        return {p["metadata"]["name"]: p["status"].get("phase") for p in pods}

    done = {}
    for _ in range(72):
        done = {name for name, phase in phases().items() if phase == "Running"}
        if len(done) == ${toString (builtins.length readers + builtins.length hosted + 2)}:
            break
        machine.sleep(5)
    machine.succeed("systemctl is-active swaps")

    read = {name: machine.execute(K + f"logs {name}")[1].strip() for name in sorted(done)}
    print(read)
    theirs = [name for name, said in read.items() if said == "host"]
    assert not theirs, f"{len(theirs)} of {len(read)} pods read the host through their volume: {theirs}"
    ours = [name for name, said in read.items() if said == "mine"]
    few = [kind for kind in ("reader", "hosted") if sum(n.startswith(kind) for n in ours) < 12]
    if few:
        print(machine.execute(K + "get pods -o wide")[1])
        print(machine.execute("tail -n 3 /var/log/pods/*/reader/*.log")[1])
    assert not few, f"too few of {few} read their volume: {read}"

    # What is mounted below a host path is there for the pod, and the host
    # keeps it when the place the pod was mounted from is given up.
    assert read.get("whole") == "tree" and read.get("below") == "below", read
    assert machine.succeed(K + "exec whole -- cat /at/in/whose").strip() == "below"
    machine.succeed("mountpoint /srv/volume/tree/in")
    assert machine.succeed("cat /srv/volume/tree/in/whose").strip() == "below"

    machine.succeed("systemctl stop swaps")
    machine.wait_until_succeeds("test -z \"$(ls /run/engenho/pins)\"", timeout=120)
    machine.succeed("test $(grep -c /run/engenho/pins /proc/self/mountinfo) = 1")
  '';
}
