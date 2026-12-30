{ pkgs }:
let
  version = "v1.34.13";
in
pkgs.runCommand "kubernetes-conformance-${version}" {
  src = pkgs.fetchurl {
    url = "https://dl.k8s.io/release/${version}/kubernetes-test-linux-amd64.tar.gz";
    sha256 = "150c5117e2d5c1aef937800190d1ca47226e231cf12338021bf1fb781f73560b";
  };
  kubectl = pkgs.fetchurl {
    url = "https://dl.k8s.io/release/${version}/bin/linux/amd64/kubectl";
    sha256 = "b4bb494e9466a7a94bb851414548bc0d3e2f8da90757e6eccc3371e648648591";
  };
} ''
  mkdir -p $out/bin
  install -m755 $kubectl $out/bin/kubectl
  tar xzf $src -C $out/bin --strip-components=3 kubernetes/test/bin/e2e.test kubernetes/test/bin/ginkgo
''
