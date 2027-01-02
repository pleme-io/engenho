{ pkgs, carrier }:
pkgs.runCommand "engenho-bus-chart" { nativeBuildInputs = [ pkgs.yq-go ]; } ''
  cp -r ${../engenho-bus/chart} $out
  chmod -R +w $out
  yq -i '.image = "nix:${carrier}"' $out/values.yaml
''
