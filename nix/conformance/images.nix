{ pkgs }:
let
  anonymous = pkgs.writeText "no-credentials.json" (builtins.toJSON { auths = { }; });
  one = name: digest: hash: (pkgs.dockerTools.pullImage {
    imageName = "registry.k8s.io/${pkgs.lib.head (pkgs.lib.splitString ":" name)}";
    finalImageTag = pkgs.lib.last (pkgs.lib.splitString ":" name);
    imageDigest = "sha256:${digest}";
    os = "linux";
    arch = "amd64";
    inherit hash;
  }).overrideAttrs { REGISTRY_AUTH_FILE = anonymous; };
in
[
  (one "pause:3.10.1" "278fb9dbcca9518083ad1e11276933a2e96f23de604a3a08cc3c80002767d24c" "sha256-okwwg3Tclhh/BlzSA2BBIpT261HH2zXgEi0Z+PMTtnQ=")
  (one "etcd:3.6.4-0" "e36c081683425b5b3bc1425bc508b37e7107bb65dfa9367bf5a80125d431fa19" "sha256-OyOcKrQGi1lqztV6hezfAHtUrvXt1iUNIfbvKbFLJWk=")
  (one "e2e-test-images/agnhost:2.56" "352a050380078cb2a1c246357a0dfa2fcf243ee416b92ff28b44a01d1b4b0294" "sha256-WJXS+Yvq6hJuUew+u5GLeIWKAGaAEk3/H0acKp5lkmI=")
  (one "e2e-test-images/httpd:2.4.38-4" "148b022f5c5da426fc2f3c14b5c0867e58ef05961510c84749ac1fddcb0fef22" "sha256-BORcvKP8raPzmpH8OU47KdbeuWMxqVWgIBAIAm0q4vk=")
  (one "e2e-test-images/httpd:2.4.39-4" "3fe7acf013d1264ffded116b80a73dc129a449b0fccdb8d21af8279f2233f36e" "sha256-9jspDdKXqAgqZXlFb9atNkwnI575h4UC4EpMdyz6cZA=")
  (one "e2e-test-images/nautilus:1.7" "80ba6c8c44f9623f06e868a1aa66026c8ec438ad814f9ec95e9333b415fe3550" "sha256-F5VOtAITWzTA3yhY3+zHqqGTr1fDQ8lz/RmoXAMYOOw=")
  (one "e2e-test-images/busybox:1.37.0-1" "0ffbe172f8d245c83f285c6992b452c53d085661e03ddfd3b484332026e6c8bb" "sha256-uyclqyLDg+7PZo8FVpCpDhyaHKQe62jePECKOzGXxDA=")
  (one "e2e-test-images/sample-apiserver:1.29.2" "19d4ecf1e0731b9ea55aca9c070d520f68b96ed0defbcc0e4eefe97b3d663ca3" "sha256-PwP4pswbLypJeWqIT7l1ZAdJfCxL2KRCyjrANq6jfH4=")
  (one "e2e-test-images/jessie-dnsutils:1.7" "24aaf2626d6b27864c29de2097e8bbb840b3a414271bf7c8995e431e47d8408e" "sha256-wQGgP/agL1TlyBlNa5PVFmdXsQ60Frs1gIEge4D/nw0=")
  (one "e2e-test-images/nginx:1.14-4" "5c99cf6a02adda929b10321dbf4ecfa00d87be9ba4fb456006237d530ab4baa1" "sha256-wTtyx7tP+0MEuwbpC77Po60otZsfmTEUYOA0q5Kq9kM=")
  (one "e2e-test-images/nginx:1.15-4" "db048754ae68ae337d8fa96494c96d2a1204c3320f5dcf7e8e71085adec85da6" "sha256-peZORT2SMUOBlN0GPxu6TqZayJzofFA4Gx/pGItCYm4=")
  (one "e2e-test-images/nonewprivs:1.3" "8ac1264691820febacf3aea5d152cbde6d10685731ec14966a9401c6f47a68ac" "sha256-AYyWrdHm+PjEwPDtiSvFMXhpa5s+DxmoKdAOIou1gEU=")
]
