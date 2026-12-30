{ pkgs }:
let
  inherit (pkgs) lib;

  image = pkgs.dockerTools.buildImage {
    name = "docker.io/library/conformance";
    tag = "1";
    copyToRoot = pkgs.buildEnv { name = "conformance-root"; paths = [ pkgs.busybox ]; pathsToLink = [ "/bin" ]; };
    config = {
      Cmd = [ "/bin/sh" ];
      Env = [ "PATH=/bin" ];
    };
  };

  pauseRef = "registry.k8s.io/pause:3.10.2";

  pause = pkgs.dockerTools.buildImage {
    name = "registry.k8s.io/pause";
    tag = "3.10.2";
    copyToRoot = pkgs.buildEnv {
      name = "pause-root";
      paths = [
        pkgs.pkgsStatic.busybox
        (pkgs.writeTextFile { name = "pause"; destination = "/bin/pause"; executable = true; text = "#!/bin/sh\nexec sleep 2147483647\n"; })
      ];
      pathsToLink = [ "/bin" ];
    };
    config = {
      Entrypoint = [ "/bin/pause" ];
      Env = [ "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin" ];
    };
  };

  # The images are there before the kubelet asks: a machine under test has no registry.
  imagesBefore = runtime: script: {
    systemd.services.conformance-image = {
      wantedBy = [ "multi-user.target" ];
      after = [ "${runtime}.service" ];
      requires = [ "${runtime}.service" ];
      before = [ "engenho-daemon.service" ];
      requiredBy = [ "engenho-daemon.service" ];
      serviceConfig = { Type = "oneshot"; RemainAfterExit = true; };
      inherit script;
    };
  };

  ca = pkgs.runCommand "the-ca-of-the-test" { nativeBuildInputs = [ pkgs.openssl ]; } ''
    mkdir $out
    openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out $out/ca.key
    openssl req -x509 -new -key $out/ca.key -days 36500 -subj "/CN=engenho-ca" \
      -addext "keyUsage=critical,keyCertSign,cRLSign" -out $out/ca.crt
  '';
in
rec {
  inherit image pause pauseRef imagesBefore;

  # The machines of a test: each with a kernel of its own (`machines`), or all on
  # the kernel of the builder (`containers`), which takes far less memory and asks
  # the builder for `uid-range`. What boots, loads a kernel module or switches to
  # a specialisation is tested in machines.
  running = inside: nodes: {
    machines.nodes = lib.mapAttrs (_: node: {
      imports = [ node ];
      virtualisation = { memorySize = 2048; cores = 2; diskSize = 4096; };
    }) nodes;
    containers.containers = nodes;
  }.${inside};

  # The account of the pods. A container inside a build knows 65536 accounts, and
  # those engenho gives a namespace begin above them, so there the pod names one.
  account = inside: lib.optionalAttrs (inside == "containers") {
    securityContext = { runAsUser = 1000; runAsGroup = 1000; };
  };

  containerd = {
    imports = [
      (imagesBefore "containerd" (lib.concatMapStringsSep "\n" (i: "${pkgs.containerd}/bin/ctr -n k8s.io images import ${i}") [ image pause ]))
    ];
    virtualisation.containerd.enable = true;
  };

  meshOf = nodes: name: "${nodes.${name}.networking.primaryIPAddress}:7946";

  # One of the machines of the system `system`, every one of which holds its key.
  # The first of `members` forms it.
  memberOf = { system, members, name, nodes, shared ? { } }: {
    networking.firewall.enable = false;
    environment.systemPackages = [ pkgs.kubectl pkgs.iptables ];
    systemd.tmpfiles.rules = [
      "d /var/lib/shared-ca 0700 root root -"
      "C /var/lib/shared-ca/ca.crt 0600 root root - ${ca}/ca.crt"
      "C /var/lib/shared-ca/ca.key 0600 root root - ${ca}/ca.key"
    ];
    services.engenho = {
      enable = true;
      daemon.enable = true;
      config = {
        cluster.shared = {
          name = system;
          caCertPath = "/var/lib/shared-ca/ca.crt";
          caKeyPath = "/var/lib/shared-ca/ca.key";
          identityKeyPath = "/var/lib/engenho-mesh/node.key";
          seeds = lib.optionals (name != builtins.head members) (map (meshOf nodes) (lib.remove name members));
        } // shared;
        fabric.quic.bind = meshOf nodes name;
        runtime = {
          nodeName = name;
          listenAddr = "0.0.0.0:6443";
          tls.extraSans = [ nodes.${name}.networking.primaryIPAddress ];
        };
      };
    };
  };
}
