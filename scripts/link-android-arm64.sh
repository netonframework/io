#!/usr/bin/env bash
# Kotlin/Native 2.5.0 ships an Intel-only NDK driver on Apple Silicon.
# Keep the original Android API 21 libraries, using the distribution's host LLVM.
set -euo pipefail
cd "$(dirname "$0")/.."
task=:io:linkDebugTestAndroidNativeArm64
if [[ $(uname -sm) != "Darwin arm64" ]]; then
    exec ./gradlew "$task" "$@"
fi

./gradlew :io:compileTestKotlinAndroidNativeArm64 "$@"
base=${KONAN_DATA_DIR:-$HOME/.konan}
native="$base/kotlin-native-prebuilt-macos-aarch64-2.5.0"
deps="$base/dependencies"
toolchain=target-toolchain-2-osx-android_ndk
[[ -x "$deps/llvm-21-aarch64-macos-essentials-97/bin/clang" && -d "$native" ]] || {
    echo "Expected Kotlin/Native 2.5.0 and its ARM64 LLVM in $base" >&2
    exit 1
}
mkdir -p build
sandbox=$(mktemp -d "$PWD/build/android-link.XXXXXXXX")
trap 'rm -r "$sandbox"' EXIT
ln -s "$native" "$sandbox/"
dest="$sandbox/dependencies"
mkdir -p "$dest/$toolchain/bin"
for path in "$deps"/*; do
    [[ ${path##*/} == "$toolchain" ]] || ln -s "$path" "$dest/"
done
cp "$deps/.extracted" "$dest/"
for path in "$deps/$toolchain"/*; do
    [[ ${path##*/} == bin ]] || ln -s "$path" "$dest/$toolchain/"
done
driver="$dest/$toolchain/bin/aarch64-linux-android21-clang"
cat > "$driver" <<'DRIVER'
#!/usr/bin/env bash
set -eu
root=$(cd "$(dirname "$0")/../.." && pwd)
ndk="$root/target-toolchain-2-osx-android_ndk"
exec "$root/llvm-21-aarch64-macos-essentials-97/bin/clang" \
    --target=aarch64-linux-android21 -fno-addrsig -fuse-ld=lld \
    --rtlib=libgcc --unwindlib=libgcc --sysroot="$ndk/sysroot" \
    -L"$ndk/aarch64-linux-android/lib64" -L"$ndk/sysroot/usr/lib/aarch64-linux-android/21" \
    -L"$ndk/sysroot/usr/lib/aarch64-linux-android" -resource-dir="$ndk/lib64/clang/8.0.7" \
    -L"$ndk/lib/gcc/aarch64-linux-android/4.9.x" "$@"
DRIVER
chmod +x "$driver"
KONAN_DATA_DIR="$sandbox" ./gradlew --no-daemon -Pkonan.data.dir="$sandbox" \
    "$task" --rerun "$@"
file neton-io/build/bin/androidNativeArm64/debugTest/test.kexe | grep 'ARM aarch64.*interpreter /system/bin/linker64'
