{ pkgs, module, package }:
let
  disk = "/mnt/disk";
  later = "/mnt/later";
  device = "/dev/vdb";
  seconds = "8642";
in
pkgs.testers.runNixOSTest {
  name = "a-disk-the-host-unmounts-is-free";

  nodes.machine = {
    imports = [ module ];
    virtualisation = {
      memorySize = 2048;
      cores = 2;
      emptyDiskImages = [ 64 ];
      fileSystems.${disk} = {
        inherit device;
        fsType = "ext4";
        autoFormat = true;
      };
    };
    environment.systemPackages = [ pkgs.kubectl pkgs.util-linux ];
    environment.etc."engenho/manifests.d/pods.yaml".text = builtins.toJSON {
      apiVersion = "v1";
      kind = "Pod";
      metadata = { name = "stays"; namespace = "default"; };
      spec = {
        nodeName = "machine";
        restartPolicy = "Never";
        automountServiceAccountToken = false;
        containers = [
          {
            name = "stays";
            image = "nix:${pkgs.coreutils}";
            command = [ "sleep" seconds ];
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
        nativeMounts = "every_pod";
      };
    };
  };

  testScript = ''
    machine.wait_for_unit("engenho-daemon.service")
    find = "pgrep -xf '[^ ]*sleep ${seconds}'"
    machine.wait_until_succeeds(find, timeout=300)
    pid = machine.succeed(find).split()[0]
    mounts = f"/proc/{pid}/mountinfo"

    with subtest("the pod has mounts of its own and saw the disk when it started"):
        machine.succeed(f"test $(readlink /proc/{pid}/ns/mnt) != $(readlink /proc/1/ns/mnt)")
        machine.succeed(f"grep -F ' ${disk} ' {mounts}")

    with subtest("a disk the machine unmounts is free while the pod runs"):
        machine.succeed("umount ${disk}")
        machine.fail(f"grep -F ' ${disk} ' {mounts}")
        machine.succeed("wipefs -a ${device}")
        machine.succeed(f"kill -0 {pid}")

    with subtest("a disk mounted later is seen by the pod and not writable to it"):
        machine.succeed("mkdir -p ${later} && mount -t tmpfs -o mode=0777 tmpfs ${later}")
        machine.succeed(f"grep -F ' ${later} ' {mounts}")
        kubectl = "KUBECONFIG=/var/lib/engenho/kubeconfig kubectl exec stays -- "
        machine.succeed(kubectl + "sleep 0")
        machine.fail(kubectl + "touch ${later}/written")
        machine.fail("test -e ${later}/written")
  '';
}
