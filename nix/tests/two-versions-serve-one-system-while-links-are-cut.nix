{ pkgs, before, after }:
import ../a-system-is-replaced-machine-by-machine.nix {
  inherit pkgs before after;
  name = "two-versions-serve-one-system-while-links-are-cut";
  cuts = true;
}
