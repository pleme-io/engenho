# Eval-time proof that the typed surface behaves, without building engenho.
#
# Runs the option machinery over `typed-config.nix` alone (the trio's own
# `settings` option is stubbed) so the test stays IFD-free and pins the three
# properties that make the module worth having:
#
#   1. an unset leaf is ABSENT from the rendered YAML, not `null`
#   2. a set leaf lands at its snake_case wire key
#   3. a bad enum value FAILS EVAL rather than reaching the node
#   4. the deprecated `teia` options render nothing and warn (§5.1)
#   5. a node-local listener address that is not a loopback `IP:port`
#      literal FAILS EVAL, on both listeners (T4.9)
{ pkgs ? import <nixpkgs> { } }:
let
  inherit (pkgs) lib;

  # Stand-in for the top-level `warnings` option that NixOS, nix-darwin and
  # home-manager each declare; typed-config.nix writes to it.
  warningsStub = { lib, ... }: {
    options.warnings = lib.mkOption {
      type = lib.types.listOf lib.types.str;
      default = [ ];
    };
  };

  # Evaluate typed-config.nix with a stub for the option the trio owns.
  evalConfig = userConfig:
    (lib.evalModules {
      modules = [
        ../typed-config.nix
        # Stand-in for `mkModuleTrio`'s `settings` (types.attrs).
        ({ lib, ... }: {
          options.services.engenho.settings = lib.mkOption {
            type = lib.types.attrs;
            default = { };
          };
        })
        warningsStub
        userConfig
      ];
      specialArgs = { inherit pkgs; };
    }).config;
  evalWith = userConfig: (evalConfig userConfig).services.engenho.settings;
  warningsOf = userConfig: (evalConfig userConfig).warnings;

  # Same, but with a home-manager-shaped context: `config.home.homeDirectory`
  # exists. This is what `dataDir`'s default keys off to tell a per-user agent
  # from a system daemon.
  evalAsHomeManager = userConfig:
    (lib.evalModules {
      modules = [
        ../typed-config.nix
        ({ lib, ... }: {
          options.services.engenho.settings = lib.mkOption {
            type = lib.types.attrs;
            default = { };
          };
          options.home.homeDirectory = lib.mkOption { type = lib.types.str; };
          config.home.homeDirectory = "/Users/probe";
        })
        warningsStub
        userConfig
      ];
      specialArgs = { inherit pkgs; };
    }).config.services.engenho.settings;

  # ── 1. Absence, not null ────────────────────────────────────────────────
  # THE property this module exists for. engenho's tiered fold supplies its
  # own prescribed defaults — including the DERIVED per-node cluster name. A
  # key written as `null` is read as an explicit operator opinion and
  # SUPPRESSES that fold, so an "empty" config would silently un-derive every
  # node's identity. Absence is the only correct encoding of "unset".
  empty = evalWith { };

  # ── 2. Set leaves reach their wire keys ─────────────────────────────────
  populated = evalWith {
    services.engenho.config = {
      runtime = {
        listenAddr = "0.0.0.0:6443";
        kubeletBackend = "fake";
        tls.enabled = false;
      };
      scheduler.strategy = "bin_pack";
      controllers.enable = { gc = false; };
      networking.datapathMode = "compute_only";
      teia.servers = [ "nats://10.0.0.1:4222" ];
    };
  };

  # ── teia is deprecated: kept as options, never rendered (§5.1) ──────────
  # Every teia leaf set, as a consumer that predates the deprecation would.
  legacyTeia = {
    services.engenho.config.teia = {
      servers = [ "nats://10.0.0.1:4222" ];
      cluster = "rio";
      credentialsPath = "/etc/nats/engenho.creds";
      connectTimeoutSeconds = 15;
    };
  };
  teiaDeprecated = w: lib.any (lib.hasInfix "services.engenho.config.teia is deprecated") w;

  # ── T4.9: ONE rule, BOTH node-local listeners ───────────────────────────
  # engenho governs the kubelet HTTP surface (:10250) and the etcd v3 façade
  # (:2379) with a single rule — `NodeLocalListener::ALL` over
  # `LoopbackAddr` — because neither can authenticate its callers yet. So
  # they are tested by a single table: an address is fed to BOTH options and
  # both must agree with engenho about it.
  nodeLocalFields = [ "kubeletListenAddr" "etcdListenAddr" ];
  addrEvals = field: raw:
    (builtins.tryEval
      (evalWith { services.engenho.config.runtime.${field} = raw; })).success;

  # The spellings `LoopbackAddr` ACCEPTS, including 127.0.0.0/8's far end, an
  # OS-assigned port, and the IPv4-mapped v6 form.
  #
  # ★ THIS IS THE POSITIVE CONTROL. Without it the refusal table below is
  # vacuously satisfiable: a type that refused every address — or an option
  # that stopped existing and made every `evalWith` throw — would pass it
  # while the surface was useless.
  acceptedAddrs = [
    "127.0.0.1:10250"
    "127.0.0.1:10251"
    "127.0.0.1:0"
    "127.255.255.254:10250"
    "[::1]:10250"
    "[::ffff:127.0.0.1]:10250"
  ];

  # The spellings it REFUSES: off-loopback literals (the widening the rule
  # exists to stop), a hostname, a port-less address, and the two RANGE cases
  # — `127.300.0.1:10250`, `127.0.0.1:99999` — that Rust's `SocketAddr` parse
  # also rejects, so under a loose `[0-9]{1,3}` / `[0-9]{1,5}` they would
  # have evaluated green and died at daemon start.
  #
  # `""` is refused deliberately, and it is the one value engenho itself is
  # ambiguous about: `from_yaml_with_defaults` lets an empty string disable a
  # listener, while `resolve_progressively` — the fold the daemon actually
  # boots on — reads it as "defer to the tier below" and hands back the
  # prescribed `127.0.0.1:2379`. An operator writing `""` to turn the etcd
  # façade off would get it bound and believe otherwise, so this surface
  # never renders one.
  refusedAddrs = [
    "0.0.0.0:10250"
    "[::]:2379"
    "10.0.0.5:10250"
    "100.64.0.1:10250"
    "[fe80::1]:10250"
    "[::ffff:10.0.0.5]:10250"
    "localhost:10250"
    "127.0.0.1"
    "127.0.0.1:99999"
    "127.300.0.1:10250"
    ""
  ];

  wronglyRefused =
    lib.filter (raw: !(lib.all (f: addrEvals f raw) nodeLocalFields)) acceptedAddrs;
  wronglyAccepted =
    lib.filter (raw: lib.any (f: addrEvals f raw) nodeLocalFields) refusedAddrs;

  # Both listeners moved within loopback, as a node colliding with k3s would.
  nodeLocal = evalWith {
    services.engenho.config.runtime = {
      kubeletListenAddr = "127.0.0.1:10251";
      etcdListenAddr = "[::1]:12379";
    };
  };

  checks = [
    # An empty config renders EXACTLY ONE key, and that exception is
    # deliberate. `podman_binary` is derived rather than deferred because
    # engenho's own fold resolves `podman` from `$PATH`, and the launchd agent
    # this module generates has no podman on its PATH — measured 2026-08-28,
    # where every pod sat with no status for hours and the only symptom was an
    # empty k9s screen. nix knows the store path; the running daemon does not.
    #
    # Asserted as an EXACT equality rather than a "contains" so the exception
    # cannot quietly grow a second member: any other leaf that starts leaking
    # into an empty config still fails this check.
    { name = "unset-config-renders-only-the-derived-podman-binary";
      ok = empty == { runtime.podman_binary = "${pkgs.podman}/bin/podman"; };
      got = builtins.toJSON empty; }

    # And the exception is SCOPED: a node that drives no containers names no
    # container runtime, so the `fake` backend renders empty after all.
    { name = "fake-backend-renders-no-podman-binary";
      ok = !((evalWith {
               services.engenho.config.runtime.kubeletBackend = "fake";
             }).runtime ? podman_binary);
      got = builtins.toJSON (evalWith {
              services.engenho.config.runtime.kubeletBackend = "fake";
            }); }

    { name = "no-null-leaks-into-yaml";
      ok = !(lib.hasInfix "null" (builtins.toJSON populated));
      got = builtins.toJSON populated; }

    { name = "camelCase-option-becomes-snake_case-key";
      ok = populated.runtime.listen_addr == "0.0.0.0:6443";
      got = builtins.toJSON (populated.runtime or { }); }

    { name = "nested-tls-is-projected";
      ok = populated.runtime.tls.enabled == false;
      got = builtins.toJSON (populated.runtime.tls or { }); }

    { name = "enum-value-passes-through";
      ok = populated.scheduler.strategy == "bin_pack"
        && populated.networking.datapath_mode == "compute_only";
      got = builtins.toJSON { s = populated.scheduler; n = populated.networking; }; }

    { name = "unset-sections-absent-when-others-set";
      # `consistency` and `revoada` were never touched above — they must not
      # appear at all, or they would suppress engenho's own defaults.
      ok = !(populated ? consistency) && !(populated ? revoada);
      got = builtins.toJSON (lib.attrNames populated); }

    # ── 4. teia: evaluates, renders nothing, warns ───────────────────────
    # `populated` above sets `teia.servers` among real settings: the section
    # must not reach the YAML, because engenho no longer reads it.
    { name = "deprecated-teia-is-not-rendered";
      ok = !(populated ? teia) && !((evalWith legacyTeia) ? teia);
      got = builtins.toJSON { populated = lib.attrNames populated;
                              legacy = evalWith legacyTeia; }; }

    { name = "setting-any-teia-option-warns";
      ok = lib.all (u: teiaDeprecated (warningsOf u)) [
        legacyTeia
        { services.engenho.config.teia.servers = [ "nats://10.0.0.1:4222" ]; }
        { services.engenho.config.teia.cluster = "rio"; }
      ];
      got = builtins.toJSON (warningsOf legacyTeia); }

    { name = "unset-teia-does-not-warn";
      ok = warningsOf { } == [ ];
      got = builtins.toJSON (warningsOf { }); }

    { name = "fabric-in_binary-renders-at-its-wire-key";
      ok = (evalWith { services.engenho.config.fabric = "in_binary"; }).fabric or null
        == "in_binary";
      got = builtins.toJSON (evalWith { services.engenho.config.fabric = "in_binary"; }); }

    { name = "a-nats-fabric-is-rejected-at-eval";
      ok = !(builtins.tryEval
        (evalWith { services.engenho.config.fabric = "nats"; })
      ).success;
      got = "expected eval failure for fabric=nats"; }

    { name = "partial-controller-toggle-emits-only-what-was-set";
      ok = populated.controllers.enable == { gc = false; };
      got = builtins.toJSON (populated.controllers or { }); }

    # ── 3. A bad enum must FAIL EVAL ────────────────────────────────────
    # The whole point: `kubelet_backend = "docker"` in a freeform attrset
    # evaluates fine, renders fine, and dies on the node at boot. Typed, it
    # cannot get that far.
    { name = "bad-enum-is-rejected-at-eval";
      ok = !(builtins.tryEval
        (evalWith { services.engenho.config.runtime.kubeletBackend = "docker"; })
      ).success;
      got = "expected eval failure for kubeletBackend=docker"; }

    # engenho refuses `kubelet_backend: cri` when its config is parsed (T5.9),
    # so the typed surface refuses it at eval: a node must never be handed a
    # config its daemon will not start on.
    { name = "refused-cri-backend-is-rejected-at-eval";
      ok = !(builtins.tryEval
        (evalWith { services.engenho.config.runtime.kubeletBackend = "cri"; })
      ).success;
      got = "expected eval failure for kubeletBackend=cri"; }

    { name = "bad-scheduler-strategy-is-rejected";
      ok = !(builtins.tryEval
        (evalWith { services.engenho.config.scheduler.strategy = "random"; })
      ).success;
      got = "expected eval failure for scheduler.strategy=random"; }

    # ── 5. Node-local listeners are loopback-only, AT EVAL (T4.9) ───────
    # The defect this pins: both fields were `types.str`, so `0.0.0.0:10250`
    # evaluated, rendered, and reached the node — where engenho refused it
    # with `ConfigError::NodeLocalListener` at daemon START, under a unit
    # that restarts forever. The value is now refused by `nixos-rebuild`,
    # and the node never sees it.
    #
    # Asserted as behaviour — WHICH addresses eval accepts and refuses —
    # rather than by matching the regex, so tightening the pattern later
    # does not need this test rewritten.
    { name = "loopback-listen-addrs-are-accepted-at-eval";
      ok = wronglyRefused == [ ];
      got = builtins.toJSON { refusedButValid = wronglyRefused; }; }

    { name = "non-loopback-listen-addrs-are-rejected-at-eval";
      ok = wronglyAccepted == [ ];
      got = builtins.toJSON { acceptedButRefusedByEngenho = wronglyAccepted; }; }

    # And an accepted address still REACHES the YAML, at engenho's own wire
    # keys. A gate that rejects correctly while rendering nothing would pass
    # both tables above.
    { name = "loopback-listen-addrs-render-at-their-wire-keys";
      ok = nodeLocal.runtime.kubelet_listen_addr or null == "127.0.0.1:10251"
        && nodeLocal.runtime.etcd_listen_addr or null == "[::1]:12379";
      got = builtins.toJSON (nodeLocal.runtime or { }); }

    # ── 4. data_dir is user-appropriate ON THE HM ARM ONLY ──────────────
    # The defect this pins: `/var/lib/engenho` is engenho's own prescribed
    # default and is RIGHT for a system daemon, but an unprivileged user
    # launchd agent cannot write it. Nothing catches that at eval or at
    # activation -- the daemon boots, logs a correct-looking config, and
    # dies on `fjall open ... PermissionDenied`, restarting every 10s.
    { name = "system-arm-leaves-data_dir-to-engenho";
      # No `config.home` => system arm => stay out of the way, so engenho's
      # own /var/lib default still applies.
      #
      # Asserts the ABSENCE OF data_dir specifically, not the absence of the
      # whole `runtime` block. It used the coarser proxy until `podman_binary`
      # became a derived leaf (see the exception above) and put a legitimate
      # key in `runtime` — at which point the proxy failed while the property
      # it stood for still held. Testing the actual claim is both correct now
      # and more honest about what this check is for.
      ok = !(((evalWith { }).runtime or { }) ? data_dir);
      got = builtins.toJSON (evalWith { }); }

    { name = "home-manager-arm-derives-data_dir-under-HOME";
      # `or null` deliberately: without it a regression that drops the key
      # throws `attribute 'runtime' missing` from inside builtins.filter,
      # which fails the build but never names the row. A gate should say
      # WHICH invariant broke.
      ok = ((evalAsHomeManager { }).runtime or { }).data_dir or null
        == "/Users/probe/.local/share/engenho";
      got = builtins.toJSON ((evalAsHomeManager { }).runtime or { }); }

    { name = "explicit-data_dir-still-wins-on-the-hm-arm";
      ok = ((evalAsHomeManager {
             services.engenho.config.runtime.dataDir = "/tmp/elsewhere";
           }).runtime or { }).data_dir or null == "/tmp/elsewhere";
      got = builtins.toJSON ((evalAsHomeManager {
             services.engenho.config.runtime.dataDir = "/tmp/elsewhere";
           }).runtime or { }); }
  ];

  failed = builtins.filter (c: !c.ok) checks;
in
if failed == [ ]
then pkgs.runCommand "engenho-typed-config-test" { } ''
  echo "engenho typed-config: ${toString (builtins.length checks)} checks passed" > $out
''
else throw ''
  engenho typed-config test FAILED:
  ${lib.concatMapStringsSep "\n" (c: "  ✗ ${c.name}\n      got: ${c.got}") failed}
''
