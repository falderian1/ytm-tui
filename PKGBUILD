# Maintainer: local build
# Prebuilt package: installs the GitHub release archive built by GitHub Actions.
# Source build recipe lives in PKGBUILD.source:
#
#   makepkg -si -p PKGBUILD.source

pkgname=ytm-tui
pkgver=0.5.0
pkgrel=2
pkgdesc='Terminal YouTube Music client based on ytm-rs (prebuilt)'
arch=('x86_64')
url='https://github.com/falderian1/ytm-tui'
license=('GPL-3.0-only')
depends=('gcc-libs' 'glibc' 'openssl' 'alsa-lib' 'dbus' 'ca-certificates')
options=('!strip' '!debug')

_asset="ytm-tui-$pkgver-x86_64.tar.gz"
_url="https://github.com/falderian1/ytm-tui/releases/download/v$pkgver"
source=("$_url/$_asset" "$_url/$_asset.sha256")
sha256sums=('SKIP' 'SKIP')

prepare() {
  cd "$srcdir"
  sha256sum -c "$_asset.sha256"
}

package() {
  cp -a "$srcdir/${_asset%.tar.gz}/." "$pkgdir/"
}
