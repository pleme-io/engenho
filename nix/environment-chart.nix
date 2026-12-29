{ pkgs, maker }:
pkgs.runCommand "engenho-environment-chart" { nativeBuildInputs = [ pkgs.yq-go ]; } ''
  cp -r ${../engenho-environment/chart} $out
  chmod -R +w $out
  mkdir -p $out/crds
  ${maker}/bin/engenho-environment kind > $out/crds/environment.json
  yq -i '.image = "nix:${maker}"' $out/values.yaml
''
