{ pkgs, module, package, maker, chart, inside ? "machines" }:
let
  parts = import ../machines-under-test.nix { inherit pkgs; };
  tried = import ../environments-under-test.nix { inherit pkgs module package maker chart inside; };
  inherit (tried) environment list;

  # Asks the world before anything else and keeps the answer.
  asksFirst = pkgs.writeShellScriptBin "asks-first" ''
    if ${pkgs.busybox}/bin/wget -T 3 -qO- "http://$1/"; then echo passed; else echo shut; fi
    exec ${pkgs.busybox}/bin/sleep 1000000
  '';

  # A policy that allows everything, and a service whose other end is in the world.
  brought = world: list "brought" [
    {
      apiVersion = "networking.k8s.io/v1";
      kind = "NetworkPolicy";
      metadata.name = "anything";
      spec = { podSelector = { }; policyTypes = [ "Ingress" "Egress" ]; ingress = [ { } ]; egress = [ { } ]; };
    }
    { apiVersion = "v1"; kind = "Service"; metadata.name = "world"; spec.ports = [ { port = 80; } ]; }
    {
      apiVersion = "v1";
      kind = "Endpoints";
      metadata.name = "world";
      subsets = [ { addresses = [ { ip = world; } ]; ports = [ { port = 80; } ]; } ];
    }
  ];

  ofTheHost = pkgs.writeText "of-the-host.json" (builtins.toJSON (tried.passer // {
    metadata = { name = "of-the-host"; };
    spec = {
      hostNetwork = true;
      containers = map (one: one // { resources.requests.memory = "16Mi"; }) tried.passer.spec.containers;
    };
  }));

  environments = world: list "environments" [
    (environment "shut" {
      airgap = true;
      contents.closures = (environment "shut" { }).spec.contents.closures ++ [
        { name = "first"; path = "${asksFirst}"; args = [ world ]; }
      ];
    })
    (environment "plain" { })
    tried.passer
  ];
in
pkgs.testers.runNixOSTest {
  name = "an-airgap-is-off-until-it-is-asked-for-and-then-closed-before-anything-starts";

  imports = [ (parts.running inside {
    host = { ... }: {
      imports = [ (tried.host [ "shut" "plain" ]) ];
      system.extraDependencies = [ asksFirst ];
    };
    world = {
      networking.firewall.enable = false;
      systemd.services.page = {
        wantedBy = [ "multi-user.target" ];
        after = [ "network.target" ];
        serviceConfig.ExecStart = "${pkgs.busybox}/bin/httpd -f -p 80 -h ${pkgs.writeTextDir "index.html" "world"}";
      };
    };
  }) ];

  testScript = { nodes, containers, ... }:
    let
      address = name: (nodes // containers).${name}.networking.primaryIPAddress;
    in
    tried.script + ''
      WORLD = "${address "world"}"
      world.wait_for_unit("page.service")
      until(K + "apply -f ${environments (address "world")}")
      for name in ("shut", "plain"):
          stands(name)
      until(K + "wait --for=condition=Ready pod/passer --timeout=10s")
      at = {space: get(space, f"pod/{pod}")["status"]["podIP"] for space, pod in (("env-shut", "web"), ("env-plain", "web"))}

      with subtest("it is off where nobody asked for it, and the namespace says so"):
          said = {name: get("default", f"namespace/env-{name}")["metadata"]["annotations"].get("engenho.io/airgap") for name in ("shut", "plain")}
          assert said == {"shut": "closed", "plain": None}, said

      with subtest("the first program of it already found the road shut"):
          until(K + "-n env-shut logs first | grep -x shut")
          host.fail(K + "-n env-shut logs first | grep -e passed -e world")

      with subtest("the road out was never made"):
          roads = {space: host.succeed(by(space, "ip route")) for space in ("env-shut", "env-plain", "default")}
          print(roads)
          assert "default" not in roads["env-shut"], roads
          assert "default" in roads["env-plain"] and "default" in roads["default"], roads

      with subtest("what is brought in opens the world to one that has a road, and not to one that has none"):
          for name in ("shut", "plain"):
              host.succeed(K + f"-n env-{name} apply -f ${brought (address "world")}")
          vip = {name: get(f"env-{name}", "service/world")["spec"]["clusterIP"] for name in ("shut", "plain")}
          assert until(page("default", WORLD)).strip() == "world"
          assert until(page("env-plain", WORLD)).strip() == "world"
          assert until(page("env-plain", vip["plain"])).strip() == "world"
          refused(page("env-shut", WORLD))
          refused(page("env-shut", vip["shut"]))
          refused(page("env-shut", vip["plain"]))

      with subtest("nobody outside reaches in, though a policy there allows it"):
          world.succeed("ip route add 10.244.0.0/16 via ${address "host"}")
          asks = "${pkgs.busybox}/bin/wget -T 3 -qO- http://{}:8080/"
          world.wait_until_succeeds(asks.format(at["env-plain"]), timeout=60)
          refused(asks.format(at["env-shut"]), at=world)
          assert until(page("default", at["env-plain"] + ":8080")).strip() == "plain"
          refused(page("default", at["env-shut"] + ":8080"))
          refused(page("env-shut", at["env-plain"] + ":8080"))

      with subtest("it still reaches its own, by address and by name"):
          for asked in (at["env-shut"] + ":8080", "web", "web.env-shut.svc.cluster.local"):
              assert until(page("env-shut", asked)).strip() == "shut"

      with subtest("a pod that would have the network of the machine does not start in it"):
          host.succeed(K + "-n env-shut apply -f ${ofTheHost}")
          until(K + "-n env-shut describe pod of-the-host | grep 'its namespace is airgapped'")
          for _ in range(3):
              assert get("env-shut", "pod/of-the-host")["status"].get("phase") != "Running"
              host.sleep(2)
          host.succeed(K + "-n env-plain apply -f ${ofTheHost}")
          until(K + "-n env-plain wait --for=condition=Ready pod/of-the-host --timeout=10s")
    '';
}
