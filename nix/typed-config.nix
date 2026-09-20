# engenho — the TYPE-STRICT configuration surface.
#
# ── WHY THIS EXISTS ALONGSIDE THE TRIO ────────────────────────────────────
# `substrate/lib/module-trio.nix` gives engenho its delivery: package install,
# launchd/systemd units, and a `settings` option deployed as YAML. But that
# option is `types.attrs` — a FREEFORM attrset. A typo in it (`data_dr`, or
# `kubelet_backend = "docker"`) evaluates perfectly, renders perfectly, and
# fails at engenho's own config parse on the node, at boot, in a log nobody is
# watching.
#
# This module makes those illegal states unrepresentable at EVAL time instead:
# every leaf engenho reads is a typed option, and the rendered YAML is a
# projection of them. `nixos-rebuild` refuses a bad value; the node never sees
# one.
#
# ── ONE MODULE, ALL THREE ARMS ────────────────────────────────────────────
# The trio is instantiated with `hmNamespace = "services"`, so the option path
# is `services.engenho.*` on NixOS, Darwin AND home-manager. That is what lets
# this single typed module serve all three rather than being written out three
# times with three chances to drift.
#
# ── WHAT IS DELIBERATELY NOT AN ENUM ──────────────────────────────────────
# `revoada.topology.strategy` is `types.str`, not `types.enum`, and that is a
# measured decision rather than laziness. Its Rust enum contains `Quorum3M` and
# `Cluster3MNW`; serde's `rename_all = "snake_case"` encoding of variants that
# mix digits and consecutive capitals is not obvious (`quorum3_m`?
# `cluster3_m_n_w`? `cluster3_mnw`?), and an attempt to verify it empirically
# produced a VACUOUS result — the probe returned the default for a deliberately
# bogus value too, so it could not distinguish right from wrong.
#
# Listing guessed variants in a `types.enum` would be worse than a plain
# string: it would REJECT the two spellings that are actually correct while
# looking authoritative. The four unambiguous ones are named in the
# description; when the wire encoding is measured, this becomes an enum.
{ lib, config, pkgs, ... }:
let
  inherit (lib) mkOption mkEnableOption types;

  # A leaf whose value is only emitted when the operator sets it. Absent
  # options must not appear in the YAML at all — engenho's own tiered fold
  # supplies its prescribed defaults, and a null written into the file would
  # OVERRIDE that fold with an explicit null rather than deferring to it.
  optional = type: description: mkOption {
    inherit description;
    type = types.nullOr type;
    default = null;
  };

  # ── T4.9: the loopback-only rule, stated as a TYPE ─────────────────────
  # Two listeners bind on the node without being able to authenticate their
  # callers — the kubelet HTTP surface (:10250, which serves container logs
  # and runs `exec` inside containers) and the etcd v3 facade (:2379, which
  # reads the whole cluster state, Secrets included). Upstream binds both on
  # every interface because upstream gates both; engenho has neither gate
  # yet, so `engenho-config`'s `LoopbackAddr` refuses any other address and
  # the daemon will not start on one (`ConfigError::NodeLocalListener`).
  #
  # Without this type that refusal arrives LATE: `nixos-rebuild` goes green,
  # the closure deploys, and the node discovers at boot that its config is
  # one engenho declines. The rule belongs where the value is written.
  #
  # ★ A HOSTNAME IS REFUSED, and that is not pedantry. `localhost:10250`
  # usually resolves to loopback, but a name is resolved when it is BOUND,
  # not when it is parsed, and `/etc/hosts` can point it anywhere. Only an
  # `IP:port` literal can be proven loopback here — so `localhost:2379`
  # fails eval exactly as the daemon fails it.
  #
  # ★ NARROWER THAN THE DAEMON IN SPELLING, NEVER IN CAPABILITY. The daemon
  # accepts any literal whose IP canonicalises to loopback, which includes
  # spellings an ERE cannot reasonably carry (`[0:0:0:0:0:0:0:1]`, a port
  # written `:010250`). Every address those express has a spelling this type
  # accepts — they are synonyms, not capabilities — so nothing is
  # unreachable, unlike an enum that rejects the one correct value. The
  # inclusion direction that MATTERS is the other one: this type accepts
  # nothing `LoopbackAddr` refuses, so a green eval is never a config the
  # node will decline.
  #
  # Every literal is written as a BRACKET EXPRESSION rather than a backslash
  # escape: nix's POSIX engine accepts `\.` but rejects `\[` and `\]` outright
  # ("invalid regular expression"), which is a build failure rather than a
  # mis-match, and mixing the two styles invites reintroducing one.
  octet = "(25[0-5]|2[0-4][0-9]|1[0-9][0-9]|[1-9]?[0-9])";
  port = "(6553[0-5]|655[0-2][0-9]|65[0-4][0-9]{2}|6[0-4][0-9]{3}|[1-5][0-9]{4}|[1-9][0-9]{0,3}|0)";
  v4Loopback = "127([.]${octet}){3}";
  # IPv4 `127.0.0.0/8`, IPv6 `::1`, and the IPv4-mapped form — the three
  # families `IpAddr::to_canonical().is_loopback()` answers true for.
  loopbackAddr = types.strMatching
    "(${v4Loopback}|[[]::1[]]|[[]::ffff:${v4Loopback}[]]):${port}";

  # The etcd facade, and ONLY it, reads the empty string as "do not bind"
  # (`Listener::enabled`). The kubelet listener has no such arm — it is
  # `=> true` unconditionally — so an empty kubelet address is not a
  # disable but an unbindable one, and the rebinding supervisor would
  # retry it forever. Absence (`null`) is how either one is left to
  # engenho's own fold; empty is a different statement, and legal for one
  # listener only.
  loopbackAddrOrDisabled = types.either loopbackAddr (types.enum [ "" ]);

  controllerToggles = {
    replicaset = true; deployment = true; statefulset = true; daemonset = true;
    job = true; cronjob = true; endpoints = true; service_routing = true;
    gc = true; crd = true; namespace = true; pv_binder = true; pdb = true;
  };
in
{
  options.services.engenho.config = {
    cluster = {
      name = optional types.str ''
        Cluster identity. Defaults, in engenho itself, to a DERIVED per-node
        name (`engenho-<node>-<hash8>`) so every node has its own cluster
        without configuration and two nodes never collide.

        Leave unset unless you specifically want a shared name — setting it
        pins every node that imports this module to ONE identity, which is the
        collision the derivation exists to prevent.
      '';
      region = optional types.str "Cloud region / homelab location identifier.";
    };

    runtime = {
      listenAddr = optional types.str
        "apiserver bind address. `127.0.0.1:6443` keeps it node-local.";
      kubeletListenAddr = optional loopbackAddr ''
        Where the kubelet HTTP surface binds, as a LOOPBACK `IP:port` literal
        (default `127.0.0.1:10250`).

        The reason to set it is a collision: k3s binds `0.0.0.0:10250` on the
        same host, so a node running both moves engenho's to
        `127.0.0.1:10251`. The reason it is not a free-form string is T4.9 —
        this surface serves container logs and runs `exec` inside containers,
        and it has no authentication of its own, so engenho refuses to start
        on any address it cannot prove is loopback. Widening it is not an
        operator decision until :10250 authenticates; it is a config the
        daemon declines.

        `0.0.0.0:10250`, a LAN or tailnet address, and `localhost:10250`
        (a name, resolved at bind time, provable only then) all fail here
        rather than on the node.
      '';
      etcdListenAddr = optional loopbackAddrOrDisabled ''
        Where the etcd v3 facade binds, as a LOOPBACK `IP:port` literal
        (default `127.0.0.1:2379`). The empty string disables it.

        engenho runs no etcd and its own apiserver never speaks it. The
        facade exists because nothing in the ecosystem asks "do you have
        etcd?" — it asks to `Range` a keyspace, to `snapshot save`, to be
        pointed at `--etcd-servers`. Serving those verbs makes engenho
        substitutable for k3s to every backup tool and runbook that drives
        them.

        Loopback-only for the same reason as :10250, and a sharper one: the
        facade is read-only today, which bounds the exposure to disclosure
        rather than mutation, but what it discloses is the whole cluster
        state with Secrets in it. Upstream etcd gates :2379 behind mutual
        TLS and engenho does not yet, so `[::]:2379` fails eval here exactly
        as it fails the daemon's parse.

        ★ The empty string is legal HERE ONLY. It is the documented disable
        for this listener; the kubelet's listener has no disable arm, so the
        same value there is an address that cannot be bound. Leave either
        unset (`null`) to defer to engenho's own default — absence and empty
        are different statements.
      '';
      # ── NOT `optional`: an unprivileged agent CANNOT use the default ──
      # engenho's own prescribed default is `/var/lib/engenho`, which is
      # right for a system daemon and impossible for a per-user launchd
      # agent. Leaving it unset does not fail at eval or at activation --
      # the daemon starts, loads a config that looks entirely correct,
      # then dies on the store open:
      #
      #   raft fatal: fjall open /var/lib/engenho/store:
      #     Io(Os { code: 13, kind: PermissionDenied })
      #
      # and `KeepAlive` restarts it every 10s forever. Measured on cid:
      # a green rebuild, a loaded agent, and 2.1 MB of identical errors.
      #
      # So on the home-manager arm the default is derived from the user's
      # own home directory, making the unprivileged case correct by
      # construction rather than by every consumer remembering. On the
      # NixOS/darwin SYSTEM arms `config.home` does not exist, the default
      # stays null, and engenho's `/var/lib` default -- correct there --
      # is preserved.
      dataDir = mkOption {
        type = types.nullOr types.path;
        default =
          if config ? home && config.home ? homeDirectory
          then "${config.home.homeDirectory}/.local/share/engenho"
          else null;
        defaultText = lib.literalExpression
          "\"\${config.home.homeDirectory}/.local/share/engenho\" on home-manager, null (engenho's /var/lib default) on system arms";
        description = ''
          Durable store root. The fjall store lives at `<dataDir>/store`.

          Defaults under `$HOME` on the home-manager arm because a user
          agent cannot write `/var/lib`; unset on the system arms, where
          engenho's own `/var/lib/engenho` is correct.
        '';
      };
      durable = optional types.bool
        "`false` uses an ephemeral in-memory store — tests and dev only.";
      nodeName = optional types.str ''
        This node's name. The kubelet binds Pods whose `spec.nodeName` matches,
        and the Runtime self-registers a schedulable `Node/<nodeName>`.
        Defaults to the detected hostname.
      '';
      kubeconfigPublishPath = optional types.str ''
        Where the boot kubeconfig is published so kubectl / k9s / flux find it
        without being told. Defaults to `~/.kube/configs/engenho`, which the
        fleet's `pleme.kubeconfigs` list folds into `$KUBECONFIG`.

        Empty string disables publishing. `~/` is expanded by engenho at write
        time, not here, so a rendered config stays valid for any user.
      '';

      kubeconfigPublishVisibility = optional
        (types.enum [ "private" "group" ])
        ''
          WHO may read the published kubeconfigs. `private` = 0600 (owner only,
          the default); `group` = 0640 (owner + the file's existing group).

          ── ★ WHY THE MODE IS ENGENHO'S AND NOT A FOLLOW-UP CHMOD ─────────
          engenho is the LAST WRITER of these files. Measured on plo
          2026-09-07: a systemd oneshot existed to widen the published
          kubeconfig to 0640, reported success, the operator WAS in the owning
          group — and the file was still 0600, with ctime and mtime identical
          to engenho's own write. The unit was ordered
          `After=engenho-daemon.service`, which orders on unit START rather
          than on kubeconfig PUBLISH, so its wait loop was satisfied by the
          file left from the previous boot and the chmod landed before engenho
          rewrote it. No ordering fixes that, because the daemon republishes on
          every start.

          ── ★ THE GROUP IS NOT SET HERE ───────────────────────────────────
          engenho's publish is an in-place truncating write, so it PRESERVES
          the file's owner and group. Own the group once declaratively
          (`systemd.tmpfiles`) and engenho will never clobber it — only the
          mode ever needed to move. That is also why plo's live file was
          already `root:engenho-readers` while still being unreadable.

          An enum rather than a mode integer because these files carry a CA and
          an admin client certificate: world access is absent rather than
          discouraged.
        '';

      podKubeconfigPublishPath = optional types.str ''
        Where a POD-FACING kubeconfig is published (empty = none).

        Same credentials as `kubeconfigPublishPath`, different server address:
        the one containers can reach. In-cluster config does not work on this
        runtime yet — engenho projects a valid ServiceAccount token and its own
        authenticator returns `service account token authentication is not yet
        supported` (401, measured 2026-09-01) — so a workload that needs the
        API needs a kubeconfig, and engenho is the only thing holding both the
        admin cert and the routable address.

        Opt-in because the file embeds admin credentials.
      '';
      advertiseAddress = optional types.str ''
        The address REMOTE clients dial to reach this apiserver — a hostname or
        IP, optionally with `:port`. Empty means node-local.

        ★ Setting this does TWO things that must never be done separately: it
        becomes the `server:` of `remoteKubeconfigPublishPath`, AND its host
        half is added to the serving certificate's SANs.

        engenho already paid for the split version of this once. After the
        runtime began advertising `host.containers.internal` to pods,
        in-cluster clients still failed: the name now ROUTED, and TLS
        verification rejected it because the serving cert did not NAME it —
        two layers, one symptom, the second invisible from the first. Here
        there is one field and two readers, so a kubeconfig naming an address
        the certificate does not is unconstructible rather than merely tested
        for.

        The port is optional and defaults to the one in `listenAddr`. A
        different one is expected and fine — a reverse proxy, a tailnet
        forward, a NAT — and only the HOST reaches the certificate, because a
        certificate names hosts, not ports.
      '';

      remoteKubeconfigPublishPath = optional types.str ''
        Where to publish a kubeconfig whose `server:` is `advertiseAddress`
        (empty = none).

        The third audience, and the one that had no path.
        `kubeconfigPublishPath` writes a LOOPBACK url — correct on the node,
        useless from any other — and `podKubeconfigPublishPath` writes the
        address CONTAINERS reach. Neither serves an operator on a different
        machine, so distributing access meant copying a kubeconfig and
        hand-editing its `server:` line, which is exactly the edit that
        silently disagrees with the serving certificate.

        Opt-in because, like the pod-facing file, it embeds admin client-key
        material.
      '';

      hostPathAllowlist = optional (types.listOf types.str) ''
        Host path prefixes a pod may mount directly with a `hostPath` volume.

        EMPTY BY DEFAULT, which denies every hostPath. engenho defers hostPath
        because a pod that can name any host path can name `/`; a node opts IN
        by naming prefixes and never inherits the permission.

        Required by the `native` backend for any stateful workload: a native
        process has no mount namespace, so a volume is only honourable when its
        host path equals its mountPath, and `hostPath` is the only source that
        expresses that.

        Matching is COMPONENT-WISE, so `/Users/x/data` does not permit
        `/Users/x/data-evil`, and a path containing `..` is refused.
      '';

      # `cri` is deliberately NOT offered. engenho refuses it when its config is
      # parsed (T5.9, pending-cri: the CRI backend still drops part of every
      # Pod), so offering it here would let a green eval render a config the
      # daemon will not start on. It returns to this list when engenho lifts
      # that refusal (engenho-config `KubeletBackendKind::selection_refusal`).
      kubeletBackend = optional (types.enum [ "podman_api" "podman" "fake" "native" ]) ''
        Container runtime the kubelet drives.

        `native` runs each container as a NATIVE HOST PROCESS out of a realised
        Nix closure, with no container runtime underneath it at all. It is the
        only backend that runs a workload on darwin without a Linux VM -- both
        podman arms end at a Linux runtime, which on macOS means
        podman-machine. It accepts `nix:/nix/store/...` images and REFUSES OCI
        references rather than falling back, so a node set to `native` cannot
        silently end up running its pods in a VM.

        Tier-honest: it confines nothing yet. A container runs with the
        daemon's own privileges -- no Seatbelt profile, no container principal,
        no uid-scoped reaper. Choose it where the alternative is a whole Linux
        VM, not where you need a sandbox.

        `podman_api` (the DEFAULT) speaks podman's libpod REST API over its unix
        socket — no subprocess, typed JSON, status codes instead of parsed error
        prose, and a versioned contract instead of a command line. Requires
        `podman.socket` to be served (`systemctl enable --now podman.socket`, or
        the `--user` form for rootless); engenho logs which socket it chose so
        an operator can see WHICH container store is being driven.

        `podman` is the original SHELL-OUT backend: argv, subprocess, stdout
        parsing. It no longer serves any capability the API backend lacks — as of
        2026-09-06 `podman_api` implements the full trait including `exec` and
        `logs`. It is retained (★★ MODULARIZE, DON'T DELETE) as the fallback when
        no podman socket is served, and as a differential oracle: both backends
        must place the same bytes at the same container path.

        `fake` runs NOTHING — the mock backend, correct for a
        control-plane-only node and wrong anywhere pods must actually run.

        `cri` is not offered: engenho refuses it when its config is parsed,
        because its CRI backend still drops part of every Pod (pending-cri).

        ★ Both podman arms drive the SAME container store; the difference is
        entirely client-side. Switching between them does not migrate, restart
        or orphan anything.
      '';
      podmanPackage = mkOption {
        type = types.nullOr types.package;
        default = pkgs.podman or null;
        defaultText = lib.literalExpression "pkgs.podman";
        description = ''
          The podman package the kubelet drives. `podmanBinary` is DERIVED
          from it, so the store path is a projection of a package rather than
          a hand-copied string.

          Defaulted rather than left null because the failure it prevents is
          SILENT, and was measured in the field (2026-08-28): engenho's Rust
          `prescribed_default` selects the Podman backend, an unset
          `podmanBinary` means "resolve `podman` from $PATH", and a launchd
          agent's PATH is `/usr/bin:/bin:/usr/sbin:/sbin` — which has no
          podman. The daemon logged `spawn: No such file or directory` once
          per reconcile tick, forever, while every pod sat with no status at
          all. Nothing failed loudly; the operator just saw an empty k9s.

          Set to `null` only on a node that genuinely has no podman — e.g. a
          control-plane-only node running `kubeletBackend = "fake"`.
        '';
      };
      podmanBinary = optional types.path ''
        Explicit podman path, OVERRIDING the one derived from
        `podmanPackage`. With both this and `podmanPackage` null, engenho
        falls back to resolving `podman` from `$PATH` — precisely the case
        that fails silently under launchd. Prefer `podmanPackage`.
      '';
      leadershipTimeoutSeconds = optional types.ints.unsigned
        "Leadership lease timeout.";
      tls = {
        enabled = optional types.bool "Serve the apiserver over TLS.";
        autoGenerate = optional types.bool
          "Generate and persist a cluster CA at boot when absent.";
        extraSans = optional (types.listOf types.str) ''
          Additional Subject Alternative Names for the serving certificate, as
          plain host strings — no scheme, no port.

          engenho derives the SANs it can KNOW: `localhost`, `kubernetes`,
          `kubernetes.default`, the container host gateway, this node's name,
          and the concrete listen IP. That set answers for the NODE. It cannot
          answer for the names the cluster is REACHED BY — a tailnet address, a
          LAN alias, a `*.quero.cloud` record, a VIP in front of several
          apiservers — because those are facts about the deployment, and this is
          where the deployment states them.

          Two properties worth knowing before leaving it unset. Binding
          `0.0.0.0` yields NO listen-IP SAN at all (an unspecified address is not
          a valid SAN), so on a node reached by address rather than by name this
          list is the only thing naming it. And the PKI is generated once and
          reloaded thereafter, so adding a name later means deleting
          `<dataDir>/pki/` — the cheap moment to get this right is the first
          boot.

          Anything parsing as an IP address becomes an IP SAN; everything else
          becomes a DNS SAN, the rule `kubeadm`'s `certSANs` uses. Entries that
          duplicate a derived SAN collapse rather than erroring, so listing a
          name without first checking whether it is automatic is safe. A
          malformed entry — a URL, a `host:port`, embedded whitespace — fails the
          daemon at start with the offending value named, rather than producing a
          certificate that serves happily and verifies for nobody.
        '';
      };
    };

    scheduler = {
      strategy = optional (types.enum [ "round_robin" "bin_pack" "affinity" ])
        "Pod placement strategy.";
      namespace = optional types.str
        "Restrict scheduling to one namespace. Empty = all.";
      tickIntervalSeconds = optional types.ints.unsigned "Scheduler tick period.";
    };

    controllers = {
      enable = mkOption {
        type = types.attrsOf types.bool;
        default = { };
        example = { gc = false; pdb = false; };
        description = ''
          Per-controller on/off. Only the keys you set are emitted; the rest
          keep engenho's defaults (all on).

          Known controllers: ${lib.concatStringsSep ", "
            (lib.attrNames controllerToggles)}.
        '';
      };
      namespace = optional types.str
        "Restrict controllers to one namespace. Empty = all.";
      fallbackIntervalSeconds = optional types.ints.unsigned
        "Resync period when no watch event arrives.";
      debounceMilliseconds = optional types.ints.unsigned
        "Watch-event debounce window.";
      stuckTickAfterSeconds = optional types.ints.positive ''
        How long one tick may be in flight before liveness reads that loop
        as stalled, and the threshold below which the kubelet's pod-sync age
        keeps the node lease renewed. Must exceed the idle window the two
        settings above imply (2 * fallbackIntervalSeconds + 30 s + the
        debounce): engenho refuses the pair otherwise, since a shorter stuck
        window would call a loop mid-tick stalled before it called an idle
        one stalled. Default 120.
      '';
    };

    consistency.defaultTier = optional
      (types.enum [ "strong" "eventual_gossip" "durable_stream" "content" ])
      "Default consistency tier for store reads.";

    networking = {
      serviceCidr = optional types.str "ClusterIP allocation range.";
      datapathMode = optional
        (types.enum [ "auto" "iptables" "ipvs" "compute_only" ])
        "Service routing datapath. `compute_only` disables service routing.";
    };

    revoada.topology = {
      strategy = optional types.str ''
        Multi-node topology strategy. Unambiguous values: `solo`, `pair`,
        `mesh_all_peers`, `phalanx`. Two further Rust variants (`Quorum3M`,
        `Cluster3MNW`) exist whose snake_case wire spelling is unverified —
        see this file's header for why they are not enumerated.
      '';
      minNodes = optional types.ints.unsigned "Minimum nodes before scheduling.";
      gracePeriodSeconds = optional types.ints.unsigned
        "Grace period before topology reacts to a membership change.";
    };

    fabric = optional (types.enum [ "in_binary" ]) ''
      How engenho's parts reach one another. `in_binary` is the only value and
      engenho's own default, so leaving this unset is equivalent. There is no
      NATS value: NATS is not engenho's fabric (docs/IMPROVEMENT-PLAN.md §5.1).
    '';

    # ── DEPRECATED, KEPT (MODULARIZE, DON'T DELETE) ─────────────────────────
    # engenho no longer reads a `teia` section: `fabric: in_binary` replaced it
    # (§5.1). The options stay declared because removing them would break
    # evaluation for any consumer that still sets them. Setting any of them
    # renders NOTHING and raises a `warnings` entry instead; see `config.warnings`
    # below.
    teia = {
      servers = mkOption {
        type = types.listOf types.str;
        default = [ ];
        example = [ "nats://127.0.0.1:4222" ];
        description = ''
          DEPRECATED and ignored: engenho does not read a `teia` section
          (NATS is not engenho's fabric). Setting it raises a warning.
        '';
      };
      cluster = optional types.str
        "DEPRECATED and ignored (teia subject namespace). Setting it raises a warning.";
      credentialsPath = optional types.path
        "DEPRECATED and ignored (NATS credentials file). Setting it raises a warning.";
      connectTimeoutSeconds = optional types.ints.unsigned
        "DEPRECATED and ignored (NATS connect timeout). Setting it raises a warning.";
    };
  };

  # A deprecated `teia` option that is set is an operator who believes it does
  # something. It does not, so say so at eval, once, naming what replaced it.
  # "Set" is exactly "the old render would have emitted a `teia` section":
  # `prune` below dropped `[ ]` and `null`, so those are the unset values.
  config.warnings =
    let t = config.services.engenho.config.teia;
    in lib.optional
      (t.servers != [ ] || t.cluster != null || t.credentialsPath != null
        || t.connectTimeoutSeconds != null)
      "services.engenho.config.teia is deprecated and ignored: NATS is not engenho's fabric, and engenho no longer reads a `teia` section. Its replacement is `services.engenho.config.fabric = \"in_binary\"`, which is also the default. Remove the teia settings.";

  # ── The projection: typed options → the trio's YAML `settings` ──────────
  #
  # `mkDefault` so an operator can still drop to raw `services.engenho.settings`
  # for a key this surface does not model yet, without being blocked by a
  # conflict. Typed values win over engenho's internal defaults; raw settings
  # win over both.
  config.services.engenho.settings =
    let
      cfg = config.services.engenho.config;
      # Drop every unset leaf. An emitted `null` is NOT the same as absence:
      # engenho's progressive fold treats a present key as an explicit
      # operator opinion and stops deferring to its own prescribed default.
      prune = attrs:
        lib.filterAttrs (_: v: v != null && v != { } && v != [ ])
          (lib.mapAttrs (_: v: if lib.isAttrs v && !lib.isDerivation v then prune v else v) attrs);
    in
    lib.mkDefault (prune {
      cluster = { inherit (cfg.cluster) name region; };
      runtime = {
        listen_addr = cfg.runtime.listenAddr;
        kubelet_listen_addr = cfg.runtime.kubeletListenAddr;
        etcd_listen_addr = cfg.runtime.etcdListenAddr;
        data_dir = cfg.runtime.dataDir;
        durable = cfg.runtime.durable;
        node_name = cfg.runtime.nodeName;
        kubeconfig_publish_path = cfg.runtime.kubeconfigPublishPath;
      kubeconfig_publish_visibility = cfg.runtime.kubeconfigPublishVisibility;
      pod_kubeconfig_publish_path = cfg.runtime.podKubeconfigPublishPath;
      advertise_address = cfg.runtime.advertiseAddress;
      remote_kubeconfig_publish_path = cfg.runtime.remoteKubeconfigPublishPath;
        kubelet_backend = cfg.runtime.kubeletBackend;
        host_path_allowlist = cfg.runtime.hostPathAllowlist;
        # DERIVED, never a second hand-list: an explicit `podmanBinary` wins,
        # else the package's own bin path. So "kubelet drives podman, with no
        # resolvable podman" is not constructible by default — reaching it now
        # takes deliberately setting `podmanPackage = null` AND leaving
        # `podmanBinary` unset, which is the honest way to say "this node has
        # no podman".
        #
        # DELIBERATE EXCEPTION to this module's "an unset leaf is ABSENT"
        # rule, and the only one. Everywhere else, absence defers to engenho's
        # own tiered fold. Here the fold's answer is *wrong by construction*:
        # it resolves `podman` from `$PATH`, and nix knows something engenho
        # cannot — the store path, and that the launchd agent it generates has
        # no podman on PATH at all. So this leaf is emitted rather than
        # deferred. The `fake` arm still emits nothing, because a node that
        # drives no containers has no business naming a container runtime.
        podman_binary =
          if cfg.runtime.kubeletBackend == "fake" then
            null
          else if cfg.runtime.podmanBinary != null then
            cfg.runtime.podmanBinary
          else if cfg.runtime.podmanPackage != null then
            "${cfg.runtime.podmanPackage}/bin/podman"
          else
            null;
        leadership_timeout_seconds = cfg.runtime.leadershipTimeoutSeconds;
        tls = {
          enabled = cfg.runtime.tls.enabled;
          auto_generate = cfg.runtime.tls.autoGenerate;
          extra_sans = cfg.runtime.tls.extraSans;
        };
      };
      scheduler = {
        strategy = cfg.scheduler.strategy;
        namespace = cfg.scheduler.namespace;
        tick_interval_seconds = cfg.scheduler.tickIntervalSeconds;
      };
      controllers = {
        enable = cfg.controllers.enable;
        namespace = cfg.controllers.namespace;
        fallback_interval_seconds = cfg.controllers.fallbackIntervalSeconds;
        debounce_milliseconds = cfg.controllers.debounceMilliseconds;
        stuck_tick_after_seconds = cfg.controllers.stuckTickAfterSeconds;
      };
      consistency.default_tier = cfg.consistency.defaultTier;
      networking = {
        service_cidr = cfg.networking.serviceCidr;
        datapath_mode = cfg.networking.datapathMode;
      };
      revoada.topology = {
        strategy = cfg.revoada.topology.strategy;
        min_nodes = cfg.revoada.topology.minNodes;
        grace_period_seconds = cfg.revoada.topology.gracePeriodSeconds;
      };
      fabric = cfg.fabric;
      # No `teia`: engenho does not read it (§5.1). The deprecated options
      # above warn instead of rendering.
    });
}
