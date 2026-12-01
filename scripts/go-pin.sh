#!/bin/sh
# Prints the pinned Go Litestream commit (short): the one fixture directory under
# crates/compat/fixtures that is not a release tag. It is the single source of the pin: the build
# script, the justfile, the Python rigs and the upstream scripts read it here, and the compat
# crate's fixtures test keeps `GoVersion::Head` equal to it. Moving the pin is adding the new
# fixture directory (and removing the old one), nothing else.
set -eu
ls "$(dirname "$0")/../crates/compat/fixtures" | grep -v '^v'
