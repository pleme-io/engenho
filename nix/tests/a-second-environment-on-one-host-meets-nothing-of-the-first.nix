{ pkgs, module, package, maker, chart, inside ? "machines" }:
let
  parts = import ../machines-under-test.nix { inherit pkgs; };
  tried = import ../environments-under-test.nix { inherit pkgs module package maker chart inside; };
  inherit (tried) environment list;
  getent = "${pkgs.getent}/bin/getent";
  names = [ "one" "two" ];

  environments = list "environments" (map (name: environment name { }) names ++ [ tried.passer ]);
  open = list "open" [ (environment "three" { }) ];
in
pkgs.testers.runNixOSTest {
  name = "a-second-environment-on-one-host-meets-nothing-of-the-first";

  imports = [ (parts.running inside { host = tried.host (names ++ [ "three" ]); }) ];

  testScript = { nodes, containers, ... }: tried.script + ''
    until(K + "apply -f ${environments}")
    for name in ("one", "two"):
        stands(name)
    until(K + "wait --for=condition=Ready pod/passer --timeout=10s")
    at = {name: get(f"env-{name}", "pod/web")["status"]["podIP"] for name in ("one", "two")}
    API = "${(nodes // containers).host.networking.primaryIPAddress}:6443"

    with subtest("each reaches its own"):
        for name in ("one", "two"):
            assert until(page(f"env-{name}", f"{at[name]}:8080")).strip() == name
            assert until(page(f"env-{name}", "web")).strip() == name
            assert host.succeed(f"curl -sf -m 5 http://{at[name]}:8080/").strip() == name

    with subtest("not its pods"):
        vip = get("env-one", "service/web")["spec"]["clusterIP"]
        for space in ("env-two", "default"):
            refused(page(space, f"{at['one']}:8080"))
            refused(page(space, vip))
        refused(page("env-one", f"{at['two']}:8080"))

    with subtest("not its names"):
        def finds(space, name):
            return by(space, f"${getent} ahostsv4 {name}")

        until(finds("default", "web.env-one.svc.cluster.local"))
        until(finds("env-two", "web.env-two.svc.cluster.local"))
        refused(finds("env-two", "web.env-one.svc.cluster.local"))
        refused(finds("env-one", "web.env-two.svc.cluster.local"))

    with subtest("not its store"):
        host.succeed(by("env-one", "sh -c 'echo mine > /tmp/kept'"))
        refused(by("env-two", "cat /tmp/kept"))
        refused(by("env-two", "ls /var/lib/engenho"))
        host.succeed(K + "-n env-one create secret generic kept --from-literal=a=mine")
        assert get("env-one", "secret/kept")["data"]["a"]
        host.succeed(f"nc -z -w 3 {API.replace(':', ' ')}")
        refused(by("env-two", f"nc -z -w 3 {API.replace(':', ' ')}"))
        token = host.succeed(K + "-n env-two create token default").strip()
        asked = f"kubectl --kubeconfig /dev/null --server https://{API} --insecure-skip-tls-verify --token {token}"
        host.fail(f"{asked} -n env-one get secret kept")
        said = host.execute(f"{asked} -n env-one get secret kept 2>&1")[1]
        assert "orbidden" in said, said

    with subtest("the first goes and the second does not notice"):
        uid = get("env-two", "pod/web")["metadata"]["uid"]
        host.succeed(K + "delete environment one --timeout=60s")
        host.wait_until_fails(K + "get namespace env-one", timeout=120)
        assert get("env-two", "pod/web")["metadata"]["uid"] == uid
        assert host.succeed(page("env-two", "web")).strip() == "two"

    with subtest("an environment that is left open is as any other namespace"):
        host.succeed(H + "upgrade maker ${chart} --set edge=open")
        until(K + "rollout status deployment/maker --timeout=10s")
        until(K + "get pods -l app=maker -o jsonpath='{.items[*].spec.containers[0].command}' | grep open")
        host.succeed(K + "apply -f ${open}")
        stands("three")
        assert until(page("default", "web.env-three.svc.cluster.local")).strip() == "three"
        assert not get("env-three", "networkpolicies")["items"]

    with subtest("a pod sees its account under a path that is hidden from it, and nothing beside it"):
        host.succeed("mkdir -p /run/secrets && echo of-the-host > /run/secrets/theirs && chmod 755 /run/secrets && chmod 644 /run/secrets/theirs")
        host.succeed(K + "-n env-three delete pod asks --wait=true --timeout=30s")
        until(K + "-n env-three wait --for=condition=Ready pod/asks --timeout=10s")
        SA = "/run/secrets/kubernetes.io/serviceaccount"
        for at_path in (SA, "/var" + SA):
            host.succeed(by("env-three", f"cat {at_path}/token"))
        assert host.succeed(by("env-three", "ls /run/secrets")).split() == ["kubernetes.io"]
        refused(by("env-three", "touch /run/secrets/mine"))
  '';
}
