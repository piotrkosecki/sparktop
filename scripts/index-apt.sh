#!/bin/sh
set -eu

cd "${1:?Usage: index-apt.sh APT_DIRECTORY}"
apt-ftparchive packages pool > Packages
gzip -n -9 < Packages > Packages.gz

index_dir=$(mktemp -d)
trap 'rm -rf "$index_dir"' EXIT
cp Packages Packages.gz "$index_dir/"

# Hash the package indices without including the previous Release file.
apt-ftparchive \
    -o APT::FTPArchive::Release::Origin=sparktop \
    -o APT::FTPArchive::Release::Label=sparktop \
    release "$index_dir" > Release
