{ pkgs, module, package, part, asked, skipped ? "", atOnce ? 5, memorySize ? 3072, after ? [ ] }:
let
  inherit (pkgs) lib;

  parts = import ../machines-under-test.nix { inherit pkgs; };
  images = import ../conformance/images.nix { inherit pkgs; };
  upstream = import ../conformance/upstream.nix { inherit pkgs; };

  kubeconfig = "/var/lib/engenho/kubeconfig";

  suite = pkgs.writeShellScript "suite" ''
    label=$1 atOnce=$2 focus=$3 skip=$4
    export PATH=/run/current-system/sw/bin KUBECONFIG=${kubeconfig}
    cd /results
    exec ${upstream}/bin/ginkgo --procs=$atOnce --no-color --timeout=4h "--focus=$focus" ''${skip:+"--skip=$skip"} \
      --output-dir=/results --json-report=$label.json --junit-report=$label.xml ${upstream}/bin/e2e.test -- \
      --kubeconfig=${kubeconfig} --provider=skeleton --node-os-arch=amd64 > /results/$label.log 2>&1
  '';
in
pkgs.testers.runNixOSTest {
  name = "engenho-conformance-${part}";
  globalTimeout = 3 * 60 * 60;

  nodes.conformance = { config, ... }: {
    imports = [ module parts.containerd ];
    networking.hostName = "conformance";
    networking.firewall.enable = false;
    networking.dhcpcd.denyInterfaces = [ "veth*" ];
    virtualisation = { inherit memorySize; cores = 4; diskSize = 24576; };
    boot.kernelModules = [ "br_netfilter" "overlay" ];
    boot.kernel.sysctl = {
      "net.ipv4.ip_forward" = 1;
      "net.bridge.bridge-nf-call-iptables" = 1;
      "fs.inotify.max_user_instances" = 8192;
    };
    # Upstream builds its suite for a Linux that has its loader at the usual path.
    programs.nix-ld.enable = true;
    services.journald.extraConfig = "MaxLevelConsole=warning";
    environment.systemPackages = [ upstream pkgs.cri-tools pkgs.iptables pkgs.conntrack-tools ];
    environment.etc."cni/net.d/10-pods.conflist".source = ../conformance/10-pods.conflist;
    systemd.tmpfiles.rules = [
      "d /results 0755 root root -"
      "L+ /usr/local/bin - - - - /run/current-system/sw/bin"
    ];
    systemd.services.images-of-the-suite = {
      wantedBy = [ "multi-user.target" ];
      after = [ "containerd.service" ];
      requires = [ "containerd.service" ];
      before = [ "engenho-daemon.service" ];
      requiredBy = [ "engenho-daemon.service" ];
      serviceConfig = { Type = "oneshot"; RemainAfterExit = true; TimeoutStartSec = "infinity"; };
      script = lib.concatMapStringsSep "\n" (i: "${pkgs.containerd}/bin/ctr -n k8s.io images import ${i}") images;
    };
    services.engenho = {
      enable = true;
      inherit package;
      daemon.enable = true;
      config = {
        runtime = {
          listenAddr = "0.0.0.0:6443";
          advertiseAddress = config.networking.primaryIPAddress;
          nodeName = "conformance";
          kubeletBackend = "cri";
          hostPathAllowlist = [ "/" ];
          nativeSecurity = "off";
        };
        networking = {
          serviceCidr = "10.96.0.0/16";
          podCidr = "10.244.0.0/16";
          datapathMode = "iptables";
        };
      };
    };
  };

  # Never two of these machines at once: each waits for the one before it.
  testScript = ''
    # ${lib.concatStringsSep " " after}
    import json
    import pathlib
    import re
    import shlex

    out = pathlib.Path(conformance.out_dir)

    def suite(label, at_once, focus, skip=""):
        conformance.succeed(
            f"systemd-run --unit=suite-{label} --property=Type=oneshot --no-block "
            f"${suite} {label} {at_once} {shlex.quote(focus)} {shlex.quote(skip)}"
        )
        conformance.wait_until_succeeds(
            f"systemctl show -P ActiveState suite-{label} | grep -qxE 'inactive|failed'", timeout=4 * 3600
        )
        print(conformance.execute(f"sed -n '/^Summarizing/,$p' /results/{label}.log")[1])
        for kind in ["json", "xml", "log"]:
            conformance.copy_from_vm(f"/results/{label}.{kind}")
        return [test for part in json.loads((out / f"{label}.json").read_text()) for test in part["SpecReports"] or []]

    def named(test):
        return " ".join((test["ContainerHierarchyTexts"] or []) + [test["LeafNodeText"]])

    start_all()
    conformance.wait_for_unit("engenho-daemon.service", timeout=1800)
    conformance.wait_until_succeeds(
        "KUBECONFIG=${kubeconfig} kubectl wait --for=condition=Ready node/conformance --timeout=1s", timeout=600
    )
    first = suite("${part}", ${toString atOnce}, ${builtins.toJSON asked}, ${builtins.toJSON skipped})
    fell = sorted({named(t) for t in first if t["State"] in ("failed", "panicked", "timedout")})
    if fell:
        suite("${part}-again", 1, "|".join(re.escape(n).replace(r"\ ", " ") for n in fell))
    conformance.execute("journalctl -u engenho-daemon --no-pager > /results/${part}-engenho.log")
    conformance.copy_from_vm("/results/${part}-engenho.log")
  '';
}
