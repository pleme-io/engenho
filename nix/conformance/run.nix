{ pkgs, module, package }:
let
  inherit (pkgs) lib;

  of = signatures: lib.concatMapStringsSep "|" (s: "\\[sig-${s}\\].*\\[Conformance\\]") signatures;

  parts = [
    { part = "api"; asked = of [ "api-machinery" "auth" "cli" "instrumentation" "architecture" "scheduling" ]; skipped = "\\[Serial\\]"; }
    { part = "apps"; asked = of [ "apps" "network" ]; skipped = "\\[Serial\\]"; }
    { part = "node"; asked = of [ "node" "storage" ]; skipped = "\\[Serial\\]"; }
    { part = "alone"; asked = "\\[Serial\\].*\\[Conformance\\]|\\[Conformance\\].*\\[Serial\\]"; atOnce = 1; }
  ];

  machine = after: part: import ../tests/conformance-vm.nix (part // { inherit pkgs module package after; });
in
pkgs.symlinkJoin {
  name = "engenho-conformance-run";
  paths = lib.foldl' (done: part: done ++ [ (machine (lib.optional (done != [ ]) (lib.last done)) part) ]) [ ] parts;
}
