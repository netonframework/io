#!/usr/bin/env bash
# Local candidate only. Gradle never receives a signing key or upload credentials.
set -euo pipefail
cd "$(dirname "$0")/.."
out="${1:?fresh evidence directory required}"
mkdir "$out"
test ! -e build/staging-repo || { echo 'Use a clean checkout' >&2; exit 1; }
./gradlew --no-daemon publishAllPublicationsToStagingLocalRepository
mv build/staging-repo "$out/repository"
export GNUPGHOME="$(mktemp -d)"
trap 'gpgconf --kill gpg-agent || true; rm -rf "$GNUPGHOME"' EXIT
gpg --batch --pinentry-mode loopback --passphrase '' --quick-generate-key 'io rehearsal <ci@example.invalid>' rsa2048 sign 1d
gpg --armor --export > "$out/test-public-key.asc"
gpg --with-colons --list-keys | awk -F: '$1=="fpr"{print $10}' > "$out/test-fingerprint"
find "$out/repository/com/netonstream" -type f \( -name '*.jar' -o -name '*.klib' -o -name '*.module' -o -name '*.pom' \) -print0 |
while IFS= read -r -d '' file; do
  gpg --batch --armor --detach-sign "$file"
done
