# Clients write and read one value at a time through the Kubernetes door and the
# etcd door of three engenhos, while each of them in turn is killed, stands
# still and hears nobody, and then all are killed at once. What each was told, and when, goes to a judge that is
# not ours: Knossos, as elle-cli packs it, looks for one order that explains it.
{ pkgs, module, package, inside ? "machines" }:
let
  inherit (pkgs) lib;
  parts = import ../machines-under-test.nix { inherit pkgs; };
  members = [ "ant" "bee" "cat" ];

  judge = pkgs.fetchzip {
    url = "https://github.com/ligurio/elle-cli/releases/download/0.1.11/elle-cli-bin-0.1.11.zip";
    hash = "sha256-MG7B+bBHqokfv61BCjfCibGOOOu3i560vwBlLQEh0cU=";
    stripRoot = false;
  };

  # Each of its five writes into one register, `/root/register`, until that is
  # another one. What may or may not have happened is `:info`, and who asked is
  # never heard of again.
  clients = pkgs.writers.writePython3Bin "clients" { flakeIgnore = [ "E501" ]; } ''
    import base64
    import http.client
    import json
    import os
    import random
    import ssl
    import subprocess
    import sys
    import threading
    import time

    MEMBERS = sys.argv[1:]
    MAPS = "/api/v1/namespaces/default/configmaps"
    KEYS = ["--cacert", "/root/ca.crt", "--cert", "/root/admin.crt", "--key", "/root/admin.key"]
    # More of these, and no judge ends in an hour.
    UNKNOWN_AT_MOST = 2
    trust = ssl.create_default_context(cafile="/root/ca.crt")
    trust.load_cert_chain("/root/admin.crt", "/root/admin.key")
    lock = threading.Lock()
    index, processes, value = 0, 0, 0


    class Unknown(Exception):
        pass


    def ask(member, method, path, body=None):
        link = http.client.HTTPSConnection(member, 6443, timeout=2, context=trust)
        try:
            link.request(method, path, body and json.dumps(body), {"content-type": "application/json"})
            answer = link.getresponse()
            return answer.status, json.loads(answer.read())
        except (OSError, ValueError, http.client.HTTPException) as refused:
            raise Unknown(repr(refused))
        finally:
            link.close()


    def holds(register, number):
        return {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": register}, "data": {"n": str(number)}}


    def through_kubernetes(member, register):
        status, held = ask(member, "GET", f"{MAPS}/{register}")
        if status != 200:
            raise Unknown(status)
        return held


    def through_etcd(member, register):
        got = subprocess.run(
            ["etcdctl", "--endpoints", f"https://{member}:2379", *KEYS, "--dial-timeout", "1s", "--command-timeout", "2s",
             "get", f"/registry/configmaps/default/{register}", "-w", "json"],
            capture_output=True, text=True)
        kvs = json.loads(got.stdout).get("kvs") if got.returncode == 0 else None
        if not kvs:
            raise Unknown(got.stderr)
        return json.loads(base64.b64decode(kvs[0]["value"]))


    def tell(register, kind, what, said, process, door=""):
        global index
        with lock:
            with open(f"/root/said/{register}.edn", "a") as kept:
                kept.write(f"{{:type :{kind}, :f :{what}, :value {said}, :process {process}, :door \"{door}\", :index {index}}}\n")
            index += 1


    def fresh():
        global processes
        with lock:
            processes += 1
            return processes


    def another():
        global value
        with lock:
            value += 1
            return value


    def register_now():
        with open("/root/register") as now:
            return now.read().strip()


    def client():
        process, register, unknown = fresh(), "", 0
        while not os.path.exists("/root/enough"):
            now = register_now()
            if now != register:
                register, unknown = now, 0
            if not register:
                time.sleep(0.05)
                continue
            member = random.choice(MEMBERS)
            what = random.choice(["read", "read", "read", "write", "cas"]) if unknown < UNKNOWN_AT_MOST else "read"
            if what == "read":
                door, read = random.choice([("kubernetes", through_kubernetes), ("etcd", through_etcd)])
                tell(register, "invoke", "read", "nil", process, door)
                try:
                    tell(register, "ok", "read", read(member, register)["data"]["n"], process, door)
                except Unknown:
                    tell(register, "fail", "read", "nil", process, door)
            else:
                new, said, at = another(), None, ""
                try:
                    held = through_kubernetes(member, register) if what == "cas" else None
                except Unknown:
                    continue
                body = holds(register, new)
                said = new
                if held:
                    body["metadata"]["resourceVersion"] = held["metadata"]["resourceVersion"]
                    said = f"[{held['data']['n']} {new}]"
                tell(register, "invoke", what, said, process)
                try:
                    status, at = ask(random.choice(MEMBERS), "PUT", f"{MAPS}/{register}", body)
                    kind = {200: "ok", 409: "fail"}.get(status, "info")
                except Unknown:
                    kind = "info"
                tell(register, kind, what, said, process)
                if kind == "info":
                    process, unknown = fresh(), unknown + 1
            time.sleep(random.random() / 10)


    os.makedirs("/root/said", exist_ok=True)
    for thread in [threading.Thread(target=client) for _ in range(5)]:
        thread.start()
  '';

  member = name: { nodes, containers, ... }: {
    imports = [ module (parts.memberOf { system = "judged"; inherit members name; nodes = nodes // containers; }) ];
    # Each is killed twice, and systemd gives up after a few.
    systemd.services.engenho-daemon.startLimitIntervalSec = lib.mkForce 0;
    services.engenho = {
      inherit package;
      config.runtime = { kubeletBackend = "fake"; etcdListenAddr = "0.0.0.0:2379"; };
    };
  };
in
pkgs.testers.runNixOSTest {
  name = "the-binary-we-ship-is-judged-from-outside";

  imports = [ (parts.running inside (lib.genAttrs members member // {
    client.environment.systemPackages = [ clients pkgs.etcd ];
  })) ];

  testScript = { nodes, containers, ... }: ''
    import json
    import pathlib
    import re
    import subprocess

    ADDRESS = json.loads('${builtins.toJSON (lib.genAttrs members (name: (nodes // containers).${name}.networking.primaryIPAddress))}')
    ALL = {"ant": ant, "bee": bee, "cat": cat}
    K = "KUBECONFIG=/var/lib/engenho/kubeconfig timeout 20 kubectl "

    def whole(machine, count):
        def look(last):
            status, out = machine.execute(K + "get nodes -o json")
            nodes = json.loads(out)["items"] if status == 0 else []
            ready = [any(c["type"] == "Ready" and c["status"] == "True" for c in n.get("status", {}).get("conditions", [])) for n in nodes]
            seats = [n["metadata"].get("annotations", {}).get("engenho.io/seat") for n in nodes]
            fine = len(nodes) == count and all(ready) and seats.count("votes") == count
            if last and not fine:
                print(nodes, *(m.execute("journalctl -u engenho-daemon.service --no-pager -n 60")[1] for m in ALL.values()))
            return fine
        retry(look, timeout_seconds=300)

    ant.start()
    ant.wait_for_unit("engenho-daemon.service")
    whole(ant, 1)
    for m in (bee, cat):
        m.start()
        m.wait_for_unit("engenho-daemon.service")
    whole(ant, 3)

    client.start()
    client.wait_for_unit("multi-user.target")
    ant.succeed(
        "umask 077; cd /root; X=${pkgs.openssl}/bin/openssl; CA=/var/lib/shared-ca/ca;"
        " $X genpkey -algorithm ed25519 -out admin.key"
        " && $X req -new -key admin.key -subj /O=system:masters/CN=a-person -out admin.csr"
        " && printf 'extendedKeyUsage=clientAuth\\n' > admin.ext"
        " && $X x509 -req -in admin.csr -CA $CA.crt -CAkey $CA.key -set_serial 77 -days 30 -extfile admin.ext -out admin.crt"
    )
    for source, target in [("/var/lib/shared-ca/ca.crt", "ca.crt"), ("/root/admin.crt", "admin.crt"), ("/root/admin.key", "admin.key")]:
        text = ant.succeed(f"cat {source}")
        client.succeed(f"umask 077; cat > /root/{target} <<'END'\n{text}\nEND")
    client.succeed("touch /root/register")
    client.succeed(f"systemd-run --unit=clients -p Environment=PATH=$PATH $(readlink -f $(command -v clients)) {' '.join(ADDRESS.values())}")

    def register(name):
        """A new register, whose first value is its number alone."""
        ant.wait_until_succeeds(K + f"create configmap {name} --from-literal=n=0", timeout=60)
        first = ["invoke", "ok"]
        lines = "\n".join(f'{{:type :{kind}, :f :write, :value 0, :process 0, :door "", :index {at - 2}}}' for at, kind in enumerate(first))
        client.succeed(f"mkdir -p /root/said; cat > /root/said/{name}.edn <<'END'\n{lines}\nEND")
        client.succeed(f"echo {name} > /root/register.new; mv /root/register.new /root/register")

    def signal(m, what):
        """To its main process alone: machines on one kernel may share the cgroup."""
        m.succeed(f"kill -{what} $(systemctl show -p MainPID --value engenho-daemon.service)")

    def killed(m):
        signal(m, "KILL")

    def all_killed(_):
        for m in ALL.values():
            signal(m, "KILL")

    def stands_still(m):
        signal(m, "STOP")
        client.sleep(5)
        signal(m, "CONT")

    def hears_nobody(m):
        rules = [f"{chain} {side} {ADDRESS[other]} -j DROP" for other in ALL if ALL[other] is not m for chain, side in (("INPUT", "-s"), ("OUTPUT", "-d"))]
        for rule in rules:
            m.succeed(f"iptables -I {rule}")
        client.sleep(5)
        for rule in rules:
            m.succeed(f"iptables -D {rule}")

    tried = []
    with subtest("nothing happens to them"):
        register("calm")
        tried.append("calm")
        client.sleep(6)
    for fault in (killed, stands_still, hears_nobody):
        for name, machine in ALL.items():
            with subtest(f"{name}: {fault.__name__}"):
                called = f"{fault.__name__.replace('_', '-')}-{name}"
                register(called)
                tried.append(called)
                client.sleep(2)
                fault(machine)
                client.sleep(3)
                client.succeed(": > /root/register")
                whole(machine, 3)
    with subtest("all lose their power at once"):
        register("all-killed")
        tried.append("all-killed")
        client.sleep(2)
        all_killed(ant)
        client.sleep(3)
        client.succeed(": > /root/register")
        whole(ant, 3)
    client.succeed("touch /root/enough")
    client.wait_until_fails("systemctl is-active clients.service", timeout=60)

    def judged(name, text):
        at = pathlib.Path(f"{name}.edn")
        at.write_text(text)
        said = subprocess.run(["${pkgs.jre_headless}/bin/java", "-Xmx2g", "-jar", "${judge}/target/elle-cli-0.1.11-standalone.jar", "--model", "cas-register", str(at)], capture_output=True, text=True, timeout=900)
        # It notes things beside its verdict, on lines of their own.
        verdict = re.findall(rf"^{re.escape(str(at))}\s+(true|false)$", said.stdout, re.M)
        assert len(verdict) == 1, f"the judge says nothing of {name}: {said}"
        return bool(verdict == ["true"])

    with subtest("one order explains all that was said"):
        wrong = []
        for name in tried:
            text = client.succeed(f"cat /root/said/{name}.edn")
            count = {what: sum(what in line for line in text.splitlines()) for what in (":ok, :f :write", ":ok, :f :cas", ':info', 'ok, :f :read, :value', '"etcd"')}
            print(name, count)
            assert count[":ok, :f :write"] > 5 and count['"etcd"'] > 20, f"HARNESS: too little was asked: {name} {count}"
            if not judged(name, text):
                wrong.append(name)
                print(text)
        assert not wrong, f"no order explains {wrong}"

    with subtest("the judge can say no"):
        text = client.succeed("cat /root/said/calm.edn")
        old = [f'{{:type :{kind}, :f :read, :value {value}, :process 999, :door "", :index {10 ** 6 + at}}}' for at, (kind, value) in enumerate((("invoke", "nil"), ("ok", "0")))]
        assert not judged("told-an-old-value", text + "\n".join(old) + "\n")
  '';
}
