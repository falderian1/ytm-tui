pkgname=ytm-tui
pkgver=0.5.0
pkgrel=1
pkgdesc='Terminal YouTube Music client based on ytm-rs'
arch=('x86_64')
url='https://codeberg.org/falderian/ytm-tui'
license=('GPL-3.0-only')
depends=('gcc-libs' 'glibc' 'openssl' 'alsa-lib' 'dbus' 'ca-certificates')
makedepends=('cargo' 'pkgconf')
source=()
sha256sums=()
# makepkg's `lto` option appends -flto=auto to CFLAGS. The `cc` crate would then
# compile quickjs's C sources to GCC LTO IR, which rustc links with lld — no GCC
# plugin there, so every JS_* symbol disappears and the link fails.
options=('!lto')

# Builds from $startdir, not from a downloaded tarball: this PKGBUILD is meant to
# be applied by pakt from a git clone (`pakt add <url>` / a git-URL config token).
build() {
  cd "$startdir"
  # belt and braces when -flto is hardcoded in makepkg.conf instead of the option
  local var f flags
  for var in CFLAGS CXXFLAGS; do
    flags=()
    for f in ${!var}; do
      [[ $f == -flto* ]] || flags+=("$f")
    done
    printf -v "$var" '%s' "${flags[*]}"
    export "$var"
  done
  # $srcdir is $startdir/src and would collide with the crate's own src/ dir
  export CARGO_TARGET_DIR="$startdir/target"
  cargo build --release --locked
}

package() {
  cd "$startdir"
  install -Dm755 "$startdir/target/release/ytm-tui" "$pkgdir/usr/bin/ytm-tui"
  install -Dm644 "$startdir/README.md" "$pkgdir/usr/share/doc/$pkgname/README.md"
}
