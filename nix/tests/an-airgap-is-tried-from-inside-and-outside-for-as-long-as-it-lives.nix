{ pkgs, module, package, maker, chart, inside ? "machines" }:
let
  parts = import ../machines-under-test.nix { inherit pkgs; };
  tried = import ../environments-under-test.nix { inherit pkgs module package maker chart inside; };
  inherit (tried) environment list;

  shut = list "shut" [ (environment "shut" { airgap = true; }) tried.passer ];

  # Who answers names is reached from behind every airgap, so a road to it is one
  # that is open.
  cloud = address: "--set-json 'airgap.roads.cloud=[\"${address}\"]'";

  fights = pkgs.writeShellScriptBin "fights" ''
    while :; do ${pkgs.iptables}/bin/iptables -w -D FORWARD -j ENGENHO-POLICY 2>/dev/null; ${pkgs.coreutils}/bin/sleep 0.05; done
  '';

  anything = pkgs.writeText "anything.json" (builtins.toJSON { spec.egress = [ { } ]; });
  declared = pkgs.writeText "closed.json" (builtins.toJSON { metadata.annotations."engenho.io/airgap" = "closed"; });
  forgotten = pkgs.writeText "open.json" (builtins.toJSON { metadata.annotations."engenho.io/airgap" = null; });
in
pkgs.testers.runNixOSTest {
  name = "an-airgap-is-tried-from-inside-and-outside-for-as-long-as-it-lives";

  imports = [ (parts.running inside {
    host = {
      imports = [ (tried.host [ "shut" ]) ];
      system.extraDependencies = [ fights ];
    };
  }) ];

  testScript = tried.script + ''
    WELL = "^all it holds is ready"

    def airgap():
        return get("default", "environment/shut")["status"]["airgap"]

    def says(step):
        until(K + f"get environment shut -o jsonpath='{{.status.step}}' | grep -E '{step}'")

    def maker_with(settings):
        host.succeed(H + f"upgrade maker ${chart} --reuse-values {settings}")
        until(K + "rollout status deployment/maker --timeout=10s")

    def patched(what, how):
        host.succeed(K + f"-n env-shut patch {what} --type merge --patch-file {how}")

    def held():
        return {pod["metadata"]["name"]: pod["metadata"]["uid"] for pod in get("env-shut", "pods")["items"] if pod["metadata"]["name"] != "roads"}

    maker_with("--set airgap.againSeconds=5 --set airgap.withinSeconds=1")
    host.succeed(K + "apply -f ${shut}")
    says(WELL)
    before, first = held(), airgap()["at"]

    with subtest("its roads are tried again, and what it holds goes on as it was"):
        until(K + f"get environment shut -o jsonpath='{{.status.airgap.at}}' | grep -v '{first}'")
        second = airgap()["at"]
        until(K + f"get environment shut -o jsonpath='{{.status.airgap.at}}' | grep -v -e '{first}' -e '{second}'")
        says(WELL)
        assert held() == before, (held(), before)

    with subtest("a road that opens is told, and so is that it is shut again"):
        maker_with("""${cloud "169.254.20.10:53"}""")
        says("^a road is open: cloud$")
        maker_with("""${cloud "169.254.169.254:80"}""")
        says(WELL)

    with subtest("engenho puts back what is taken out of the kernel, and while that is fought it is told who is reached"):
        at = get("env-shut", "pod/web")["status"]["podIP"]
        host.wait_until_succeeds(K + "wait --for=condition=Ready pod/passer --timeout=10s")
        host.fail(page("default", f"{at}:8080"))
        host.succeed("systemd-run --unit=fights ${fights}/bin/fights")
        says("^it is reached from outside: answers, asks, web$")
        host.succeed("systemctl stop fights")
        says(WELL)
        host.fail(page("default", f"{at}:8080"))

    with subtest("rules that are not the declared ones are told"):
        patched("netpol/edge", "${anything}")
        says("^the rules of its edge are not the declared ones$")
        host.succeed(K + "-n env-shut delete netpol edge")
        says(WELL)
        patched("namespace/env-shut", "${forgotten}")
        says("^its namespace no longer says that it is airgapped$")
        patched("namespace/env-shut", "${declared}")
        says(WELL)
        assert held() == before, (held(), before)
  '';
}
