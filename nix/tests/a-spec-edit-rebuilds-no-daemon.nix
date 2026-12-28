# The spec is read by people and checks, so it is no input of the daemon. The
# daemon is evaluated, not built, from this tree and from the tree without its
# spec, and must be the same derivation. Without a file the daemon is made of
# it must be another one, so the comparison can say no.
{ lib, pkgs, tree, daemon }:
let
  without = part: daemon (lib.fileset.toSource {
    root = tree;
    fileset = lib.fileset.difference tree part;
  });
  whole = daemon tree;
in
if without (tree + "/spec/shiyou") != whole
then throw "engenho: an edit of spec/shiyou rebuilds the daemon."
else if without (tree + "/engenho-store/src/room.rs") == whole
then throw "engenho: the daemon does not change with its own source; this check sees nothing."
else pkgs.runCommand "a-spec-edit-rebuilds-no-daemon" { } "touch $out"
