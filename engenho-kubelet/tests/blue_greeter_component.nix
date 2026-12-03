{ system ? builtins.currentSystem
, blue ? builtins.getFlake "github:pleme-io/blue/${(builtins.fromJSON (builtins.readFile ../../flake.lock)).nodes.blue.locked.rev}"
}:
let
  src = /. + builtins.unsafeDiscardStringContext "${blue.outPath}/examples/http";
in
(blue.lib.project { inherit src; }).packages.${system}.service-greeter-component
