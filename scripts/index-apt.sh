#!/bin/sh
set -eu

cd "${1:?Usage: index-apt.sh APT_DIRECTORY}"
apt-ftparchive packages pool > Packages
gzip -n -9 < Packages > Packages.gz

release=$(mktemp)
trap 'rm -f "$release"' EXIT
apt-ftparchive \
    -o APT::FTPArchive::Release::Origin=sparktop \
    -o APT::FTPArchive::Release::Label=sparktop \
    release . > "$release"
# Write into the existing directory so the publishing worktree owns the file.
cat "$release" > Release
