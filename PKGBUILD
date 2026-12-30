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

# Builds from $startdir, not from a downloaded tarball: this PKGBUILD is meant to
# be applied by pakt from a git clone (`pakt add <url>` / a git-URL config token).
build() {
  cd "$startdir"
  export CARGO_TARGET_DIR="$srcdir/target"
  cargo build --release --locked
}

package() {
  cd "$startdir"
  install -Dm755 "$srcdir/target/release/ytm-tui" "$pkgdir/usr/bin/ytm-tui"
  install -Dm644 "$startdir/README.md" "$pkgdir/usr/share/doc/$pkgname/README.md"
}
