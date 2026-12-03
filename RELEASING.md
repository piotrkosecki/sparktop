# Releasing sparktop

Set `VERSION` in `sparktop.py`, update the wheel URLs in the README, and run
`python3 -m unittest discover -s tests -v`. Commit the changes. Build the
Python distribution with `uv build`. Build the architecture-independent Debian
package on Ubuntu or Debian with `scripts/build-deb.sh`. On macOS, with Docker:

```sh
docker run --rm -v "$PWD:/src" -w /src ubuntu:24.04 sh -ec '
  apt-get update && apt-get install -y --no-install-recommends python3
  scripts/build-deb.sh
'
```

Run the installed command with `--version` and `--help` before publishing.
Set `version` to the new version, then tag the tested source and upload the
three build artifacts:

```sh
git tag -a "v$version" -m "sparktop $version"
git push origin "v$version"
gh release create "v$version" --verify-tag --title "sparktop $version" \
  "dist/sparktop-$version.tar.gz" "dist/sparktop-$version-py3-none-any.whl" \
  "dist/sparktop_${version}_all.deb"
```

Update the Homebrew formula in `Formula/sparktop.rb` with the release's source
archive URL and SHA-256, then push the formula to `main`.

## APT archive

The `gh-pages` branch is the Pages publishing source. Its `apt/pool/`
retains the released packages. Use that branch in a separate worktree.

```sh
git fetch origin gh-pages
git worktree add ../spark-top-pages gh-pages
cp "dist/sparktop_${version}_all.deb" ../spark-top-pages/apt/pool/
```

For a fresh clone, use `git worktree add --track -b gh-pages ../spark-top-pages origin/gh-pages` instead.

Run `scripts/index-apt.sh ../spark-top-pages/apt` on a machine with
`apt-ftparchive` (Debian's `apt-utils`). The indexer can also run in Docker:

```sh
docker run --rm -v "$PWD:/src:ro" -v "$PWD/../spark-top-pages:/pages" ubuntu:24.04 sh -ec '
  apt-get update && apt-get install -y --no-install-recommends apt-utils
  /src/scripts/index-apt.sh /pages/apt
'
```

Sign on the machine that holds the archive key. Set `GNUPGHOME` to its
keyring directory (`~/.local/share/sparktop/gnupg` on the release Mac) and
`fingerprint` to the fingerprint in the README. Sign only after the package
and indices are final. Use the release keyring for the GnuPG commands only so
Git can continue to use its normal signing key.

```sh
cd ../spark-top-pages
gpg --homedir "$GNUPGHOME" --local-user "$fingerprint" --yes --output apt/InRelease --clearsign apt/Release
gpg --homedir "$GNUPGHOME" --local-user "$fingerprint" --yes --armor --output apt/Release.gpg --detach-sign apt/Release
gpg --homedir "$GNUPGHOME" --verify apt/InRelease
git add apt
git commit -m "Publish sparktop $version to APT"
git push origin gh-pages
```

The public key in `apt/sparktop.asc` is used by existing installations. Keep
the signing key in its local keyring and distribute an updated public key if
the signing key is extended or rotated.
