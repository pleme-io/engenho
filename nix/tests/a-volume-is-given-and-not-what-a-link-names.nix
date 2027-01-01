{ pkgs, module, package }:
let
  inherit (pkgs) lib;

  writers = map (n: "writer-${toString n}") (lib.range 1 24);

  # A native pod sees a volume at the path the machine has it. Its group is
  # given the volume when the pod starts.
  writer = name: {
    apiVersion = "v1";
    kind = "Pod";
    metadata = { inherit name; namespace = "default"; };
    spec = {
      nodeName = "machine";
      restartPolicy = "Never";
      automountServiceAccountToken = false;
      terminationGracePeriodSeconds = 1;
      securityContext = { runAsUser = 1000; runAsGroup = 1000; fsGroup = 2000; };
      containers = [
        {
          name = "writer";
          image = "nix:${pkgs.coreutils}";
          command = [ "sleep" "infinity" ];
          volumeMounts = [ { name = "data"; mountPath = "/srv/volume"; } ];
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
    items = volume ++ map writer writers;
  });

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
  name = "a-volume-is-given-and-not-what-a-link-names";

  nodes.machine = {
    imports = [ module ];
    networking.hostName = "machine";
    virtualisation = { memorySize = 2048; cores = 2; };
    environment.systemPackages = [ pkgs.kubectl ];
    systemd.services.swaps.serviceConfig.ExecStart = swaps;
    services.engenho = {
      enable = true;
      inherit package;
      daemon.enable = true;
      config.runtime = { kubeletBackend = "native"; nodeName = "machine"; closureSignatures = "off"; };
    };
  };

  testScript = ''
    import json

    K = "KUBECONFIG=/var/lib/engenho/kubeconfig kubectl "

    machine.wait_for_unit("engenho-daemon.service")
    machine.succeed(
        "mkdir -p /srv/volume/sub /srv/host",
        "cd /srv/volume/sub && touch $(seq 1 300)",
        "cd /srv/host && touch $(seq 1 300)",
        "ln -s /srv/host /srv/volume/link",
        "systemctl start swaps",
    )
    machine.wait_until_succeeds(K + "get namespace default", timeout=300)
    machine.succeed(K + "create -f ${manifests}")

    def running():
        pods = json.loads(machine.succeed(K + "get pods -o json"))["items"]
        return sum(p["status"].get("phase") == "Running" for p in pods)

    for _ in range(60):
        if running() == ${toString (builtins.length writers)}:
            break
        machine.sleep(5)
    machine.succeed("systemctl is-active swaps")
    print(running(), "pods run")
    if running() < 6:
        print(machine.execute(K + "describe pods")[1])
    assert running() >= 6, "too few pods were given their volume"
    given = machine.succeed("find /srv/host -gid 2000 | wc -l").strip()
    assert given == "0", f"{given} files of the host were given to the pods' group"
    machine.succeed("systemctl stop swaps")
    machine.succeed("find /srv/volume/ -name 1 -gid 2000 | grep -q .")
  '';
}
