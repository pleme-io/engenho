{ pkgs, before, after }:
import ../a-system-is-replaced-machine-by-machine.nix {
  inherit pkgs before after;
  name = "two-versions-of-engenho-share-one-system-while-it-is-upgraded";
}
