{ pkgs, module, package, maker, chart, inside ? "machines" }:
let
  parts = import ../machines-under-test.nix { inherit pkgs; };
  tried = import ../environments-under-test.nix { inherit pkgs module package maker chart inside; };
  inherit (tried) environment list;

  airgapped = name: list name [ (environment name { airgap = true; }) ];

  # Who answers names is reached from behind every airgap, so a road to it is one
  # that is open.
  leaks = "--reuse-values --set-json 'airgap.roads.cloud=[\"169.254.20.10:53\"]'";
  nobody = "--reuse-values --set-json 'airgap.roads={\"world\":[],\"names\":[],\"host\":[],\"cloud\":[]}'";
in
pkgs.testers.runNixOSTest {
  name = "nothing-starts-behind-an-airgap-until-the-closing-is-proven";

  imports = [ (parts.running inside { host = tried.host [ "shut" "leaks" "untried" ]; }) ];

  testScript = { nodes, containers, ... }: tried.script + ''
    ADDRESS = "${(nodes // containers).host.networking.primaryIPAddress}"

    def step(name):
        return get("default", f"environment/{name}")["status"]["step"]

    def names(space):
        return sorted(pod["metadata"]["name"] for pod in get(space, "pods")["items"])

    def maker_with(settings):
        host.succeed(H + f"upgrade maker ${chart} {settings}")
        until(K + "rollout status deployment/maker --timeout=10s")

    with subtest("every road is tried, from outside of what it holds and then by each pod where it stands"):
        host.succeed(K + "apply -f ${airgapped "shut"}")
        stands("shut")
        trier = get("env-shut", "pod/roads")
        assert trier["status"]["phase"] == "Succeeded", trier
        said = host.succeed(K + "-n env-shut logs roads")
        print(said)
        assert len(said.splitlines()) == 6 and said.count(": shut") == 5, said
        at = trier["status"]["hostIP"]
        assert at == ADDRESS and "host=:6443" in said, (at, said)
        for pod in ("web", "asks"):
            first = get("env-shut", f"pod/{pod}")["status"]["initContainerStatuses"][0]
            assert first["name"] == "roads" and first["state"]["terminated"]["exitCode"] == 0, first

    with subtest("one road is open, and nothing starts"):
        maker_with("""${leaks}""")
        host.succeed(K + "apply -f ${airgapped "leaks"}")
        until(K + "get environment leaks -o jsonpath='{.status.step}' | grep -x 'a road is open: cloud'")
        host.sleep(15)
        assert names("env-leaks") == ["answers", "roads"], names("env-leaks")
        assert step("leaks") == "a road is open: cloud", step("leaks")

    with subtest("one that stands is left as it is"):
        assert step("shut").startswith("all it holds is ready"), step("shut")

    with subtest("with no road to try it stands closed, and says that nobody tried"):
        maker_with("""${nobody}""")
        host.succeed(K + "apply -f ${airgapped "untried"}")
        until(K + "get environment untried -o jsonpath='{.status.step}' | grep -x 'all it holds is ready, and nobody tried its roads'")
        assert names("env-untried") == ["asks", "web"], names("env-untried")
  '';
}
