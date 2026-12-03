#!/bin/sh
set -eu

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
output=${1:-"$root/dist"}
version=$(python3 "$root/sparktop.py" --version)
version=${version#sparktop }
stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT

install -d "$stage/DEBIAN" "$stage/usr/bin" "$stage/usr/share/doc/sparktop" "$output"
chmod 0755 "$stage"
install -m 755 "$root/sparktop.py" "$stage/usr/bin/sparktop"
sed -i '1c#!/usr/bin/python3' "$stage/usr/bin/sparktop"
install -m 644 "$root/LICENSE" "$stage/usr/share/doc/sparktop/copyright"
gzip -n -9 < "$root/README.md" > "$stage/usr/share/doc/sparktop/README.md.gz"

cat > "$stage/DEBIAN/control" <<EOF
Package: sparktop
Version: $version
Section: utils
Priority: optional
Architecture: all
Maintainer: Piotr Kosecki <2283610+piotrkosecki@users.noreply.github.com>
Depends: python3 (>= 3.9), openssh-client
Homepage: https://github.com/piotrkosecki/spark-top
Description: terminal monitor for NVIDIA DGX Spark and GB10 clusters
 Displays GPU, CPU, memory, process and network telemetry. Uses existing
 SSH connections to monitor peers without installing agents on them.
EOF

dpkg-deb --root-owner-group -Zxz --build "$stage" "$output/sparktop_${version}_all.deb"
