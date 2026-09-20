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

  # ── T4.9 fixtures: the node-local listener corpus ───────────────────────
  # `deepSeq` rather than a bare `tryEval`: tryEval only catches what it
  # FORCES, and an option's type check runs when its value is forced. A
  # rejection check that forces to WHNF alone would report "rejected" for a
  # type that never ran — a green row proving nothing.
  evalRejects = userConfig:
    !(builtins.tryEval (builtins.deepSeq (evalWith userConfig) true)).success;
  rejectsAs = option: addr:
    evalRejects { services.engenho.config.runtime.${option} = addr; };

  # Copied from `engenho-config/src/node_local.rs`'s own accept/reject tests.
  # Keeping the corpora identical is the point: if the daemon's `LoopbackAddr`
  # and this typed surface ever disagree about an address, a row here fails.
  nonLoopbackAddrs = [
    "0.0.0.0:10250" # the widening an operator actually reaches for
    "[::]:2379" # its IPv6 twin
    "10.0.0.5:10250" # LAN
    "192.168.1.10:2379" # LAN
    "100.64.0.1:10250" # tailnet
    "[fe80::1]:10250" # link-local
    "[::ffff:10.0.0.5]:10250" # a LAN address wearing an IPv6 spelling
  ];
  # Refused because they cannot be PROVEN loopback here: a name is resolved
  # when it is bound, not when it is parsed, and /etc/hosts can move it.
  unprovableAddrs = [ "localhost:10250" "node.example:2379" "127.0.0.1" "::1" ];
  loopbackAddrs = [
    "127.0.0.1:10250" # the prescribed default
    "127.0.0.1:10251" # the real k3s-collision override
    "127.0.0.1:0" # an OS-assigned port
    "127.255.255.254:10250" # the far end of 127.0.0.0/8
    "[::1]:10250"
    "[::ffff:127.0.0.1]:10250"
  ];
  # A loopback address on each listener, at its wire key.
  nodeLocal = evalWith {
    services.engenho.config.runtime = {
      kubeletListenAddr = "127.0.0.1:10251";
      etcdListenAddr = "127.0.0.1:12379";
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

    # ── The stuck-tick window is an operator key, not a compiled-in 120 ──
    # It used to be a `STUCK_TICK_AFTER` const in engenho-runtime, so a node
    # whose image pulls ran past two minutes had no way to say so: its
    # kubelet tick read as hung, the lease stopped renewing and the node went
    # NotReady while it was working. Reaching its wire key here is what makes
    # it sayable from a rebuild.
    { name = "stuck-tick-after-seconds-reaches-its-wire-key";
      ok = (evalWith {
             services.engenho.config.controllers.stuckTickAfterSeconds = 300;
           }).controllers.stuck_tick_after_seconds or null == 300;
      got = builtins.toJSON (evalWith {
              services.engenho.config.controllers.stuckTickAfterSeconds = 300;
            }).controllers or { }; }

    # Unset stays ABSENT, so engenho's own fold supplies 120 rather than this
    # module writing a key that suppresses it.
    { name = "unset-stuck-tick-after-seconds-stays-absent";
      ok = !(((evalWith { }).controllers or { }) ? stuck_tick_after_seconds);
      got = builtins.toJSON (evalWith { }); }

    # 0 is the daemon's "inherit" marker, never a window: `validate` refuses
    # it. `types.ints.positive` moves that refusal to the rebuild, so a node
    # is never handed a config its daemon declines.
    { name = "zero-stuck-tick-after-seconds-is-rejected-at-eval";
      ok = !(builtins.tryEval (builtins.deepSeq (evalWith {
             services.engenho.config.controllers.stuckTickAfterSeconds = 0;
           }) true)).success;
      got = "expected eval failure for controllers.stuckTickAfterSeconds=0"; }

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

    # ── T4.9: a node-local listener binds loopback, or eval fails ────────
    # Two listeners bind on the node without being able to authenticate who
    # calls them: the kubelet surface (:10250) runs `exec` inside containers,
    # and the etcd facade (:2379) reads the whole cluster state with Secrets
    # in it. engenho-config refuses to start on any other address
    # (`ConfigError::NodeLocalListener`).
    #
    # Untyped, that refusal arrived LATE and in the worst place: the rebuild
    # goes green, the closure deploys, and the node finds out at boot that
    # its config is one the daemon declines. These rows move the refusal to
    # `nixos-rebuild`.
    { name = "non-loopback-kubelet-listen-addr-is-rejected-at-eval";
      ok = lib.all (rejectsAs "kubeletListenAddr") nonLoopbackAddrs;
      got = builtins.toJSON {
        leaked-through = lib.filter (a: !(rejectsAs "kubeletListenAddr" a))
          nonLoopbackAddrs;
      }; }

    { name = "non-loopback-etcd-listen-addr-is-rejected-at-eval";
      ok = lib.all (rejectsAs "etcdListenAddr") nonLoopbackAddrs;
      got = builtins.toJSON {
        leaked-through = lib.filter (a: !(rejectsAs "etcdListenAddr" a))
          nonLoopbackAddrs;
      }; }

    # A NAME is refused even though `localhost` almost always resolves to
    # loopback: it is resolved when it is BOUND, not when it is parsed, so
    # `/etc/hosts` can point it anywhere between this eval and that bind.
    { name = "hostname-etcd-listen-addr-is-rejected-at-eval";
      ok = lib.all (rejectsAs "etcdListenAddr") unprovableAddrs
        && lib.all (rejectsAs "kubeletListenAddr") unprovableAddrs;
      got = builtins.toJSON {
        leaked-through = lib.filter
          (a: !(rejectsAs "etcdListenAddr" a && rejectsAs "kubeletListenAddr" a))
          unprovableAddrs;
      }; }

    # The other direction, and the one that keeps this type honest: every
    # address the daemon ACCEPTS must evaluate here. A gate that rejects a
    # valid config is not a stricter gate, it is a broken one — it would send
    # an operator to raw `services.engenho.settings` and out of the typed
    # surface entirely.
    { name = "every-loopback-address-the-daemon-accepts-evaluates";
      ok = lib.all (a: !(rejectsAs "kubeletListenAddr" a)) loopbackAddrs
        && lib.all (a: !(rejectsAs "etcdListenAddr" a)) loopbackAddrs;
      got = builtins.toJSON {
        wrongly-rejected = lib.filter
          (a: rejectsAs "kubeletListenAddr" a || rejectsAs "etcdListenAddr" a)
          loopbackAddrs;
      }; }

    { name = "loopback-listener-addrs-reach-their-wire-keys";
      ok = nodeLocal.runtime.kubelet_listen_addr or null == "127.0.0.1:10251"
        && nodeLocal.runtime.etcd_listen_addr or null == "127.0.0.1:12379";
      got = builtins.toJSON (nodeLocal.runtime or { }); }

    # ── The empty string is legal for ONE listener ───────────────────────
    # `Listener::enabled` reads an empty `etcd_listen_addr` as "do not bind".
    # Its kubelet arm is `=> true` unconditionally — there is no disable —
    # so the same value there is an address that cannot be bound, and the
    # rebinding supervisor would retry it for the life of the process.
    # Asserting BOTH halves is what makes this a claim about the asymmetry
    # rather than a claim that empty strings are fine.
    { name = "empty-etcd-listen-addr-disables-the-facade";
      ok = (evalWith {
             services.engenho.config.runtime.etcdListenAddr = "";
           }).runtime.etcd_listen_addr or null == "";
      got = builtins.toJSON (evalWith {
              services.engenho.config.runtime.etcdListenAddr = "";
            }).runtime or { }; }

    { name = "empty-kubelet-listen-addr-is-rejected-at-eval";
      ok = rejectsAs "kubeletListenAddr" "";
      got = "the kubelet listener has no disable arm: empty is unbindable, not off"; }

    # Absence and empty are different statements: unset must stay ABSENT so
    # engenho's own fold supplies the default, rather than rendering a key
    # that overrides it.
    { name = "unset-listener-addrs-stay-absent";
      ok = !(((evalWith { }).runtime or { }) ? kubelet_listen_addr)
        && !(((evalWith { }).runtime or { }) ? etcd_listen_addr);
      got = builtins.toJSON (evalWith { }); }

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
