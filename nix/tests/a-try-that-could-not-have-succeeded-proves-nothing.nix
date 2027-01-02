{ pkgs, module, package, maker, chart, inside ? "machines" }:
let
  parts = import ../machines-under-test.nix { inherit pkgs; };
  tried = import ../environments-under-test.nix { inherit pkgs module package maker chart inside; };
  inherit (tried) environment list;

  airgapped = name: list name [ (environment name { airgap = true; }) ];
  keys = "169.254.169.254";
in
pkgs.testers.runNixOSTest {
  name = "a-try-that-could-not-have-succeeded-proves-nothing";

  imports = [ (parts.running inside {
    host = { nodes, containers, ... }: {
      imports = [ (tried.host [ "told" "dead" "waits" ]) ];
      # A container can not run resolvconf.
      networking.resolvconf.enable = false;
      environment.etc."resolv.conf".text = "nameserver ${(nodes // containers).world.networking.primaryIPAddress}\n";
    };
    world = { config, ... }: {
      networking.firewall.enable = false;
      services.dnsmasq = {
        enable = true;
        resolveLocalQueries = false;
        settings = {
          no-resolv = true;
          bind-interfaces = true;
          listen-address = config.networking.primaryIPAddress;
          address = "/outside.test/192.0.2.7";
          # Without this it refuses to say that there is no IPv6 address, and
          # the lookup fails as a whole.
          local = "/outside.test/";
        };
      };
      systemd.services.page = {
        wantedBy = [ "multi-user.target" ];
        after = [ "network.target" ];
        serviceConfig.ExecStart = "${pkgs.busybox}/bin/httpd -f -p 80 -h ${pkgs.writeTextDir "index.html" "world"}";
      };
    };
  }) ];

  testScript = { nodes, containers, ... }: tried.script + ''
    WORLD = "${(nodes // containers).world.networking.primaryIPAddress}"
    KEYS = "cloud=${keys}:80"
    ROADS = json.dumps({"world": [f"{WORLD}:80"], "names": ["outside.test"], "host": [":6443"], "cloud": ["${keys}:80"]})

    def status(name):
        return get("default", f"environment/{name}")["status"]

    def outside(name):
        return {one["road"].split("=")[0]: one["outside"] for one in status(name)["airgap"]["tried"]}

    def pods(name):
        return sorted(pod["metadata"]["name"] for pod in get(f"env-{name}", "pods")["items"])

    def maker_with(settings):
        host.succeed(H + f"upgrade maker ${chart} --reuse-values {settings}")
        until(K + "rollout status deployment/maker --timeout=10s")

    def says(name, step):
        until(K + f"get environment {name} -o jsonpath='{{.status.step}}' | grep -xF '{step}'")

    world.wait_for_unit("page.service")
    world.wait_for_unit("dnsmasq.service")
    maker_with(f"--set-json 'airgap.roads={ROADS}'")

    with subtest("each road was open from outside, but for one that leads nowhere here, and that one is named"):
        host.succeed(K + "apply -f ${airgapped "told"}")
        says("told", f"all it holds is ready, and no try of {KEYS} could have succeeded")
        assert outside("told") == {"world": "open", "names": "open", "host": "open", "cloud": "shut"}, status("told")
        said = host.succeed(K + "-n env-told logs roads")
        assert "answers:8099: answers" in said and said.count(": shut") == 4, said

    with subtest("the network inside is dead, so no road is proven shut and nothing starts"):
        host.succeed("iptables -t mangle -I PREROUTING -p tcp --dport 8099 -j DROP")
        host.succeed(K + "apply -f ${airgapped "dead"}")
        says("dead", "nothing inside it answered, so its roads were not tried")
        for _ in range(10):
            assert set(pods("dead")) <= {"answers", "roads"}, pods("dead")
            assert "airgap" not in status("dead"), status("dead")
            host.sleep(2)
        host.succeed("iptables -t mangle -D PREROUTING -p tcp --dport 8099 -j DROP")
        stands("dead")

    with subtest("where it was asked to wait, nothing starts until each road was seen open"):
        maker_with("--set airgap.unshown=wait")
        host.succeed(K + "apply -f ${airgapped "waits"}")
        says("waits", f"no try of {KEYS} could have succeeded")
        host.sleep(12)
        assert pods("waits") == ["answers", "roads"], pods("waits")
        world.succeed("ip address add ${keys}/32 dev lo")
        host.succeed(f"ip route add ${keys}/32 via {WORLD}")
        says("waits", "all it holds is ready")
        assert set(outside("waits").values()) == {"open"}, status("waits")
        assert pods("waits") == ["answers", "asks", "roads", "web"], pods("waits")
  '';
}
