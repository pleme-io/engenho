{ pkgs, before, after }:
import ../a-system-is-replaced-machine-by-machine.nix {
  inherit pkgs before after;
  name = "no-client-is-refused-while-a-whole-system-is-upgraded";
  services = true;
}
