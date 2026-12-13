# Maintainer: birdayz <https://github.com/birdayz>
# AUR package kaf-git: kaf built from the latest source. Siblings: kaf-bin
# (prebuilt release) and kaf-desktop-bin (the desktop app).
# CI (.github/workflows/packaging.yml) lints this file and test-builds it from the checkout.
pkgname=kaf-git
pkgver=1.0.0.r0.g0000000
pkgrel=1
pkgdesc='Kafka CLI, terminal UI and MCP server, inspired by kubectl and docker (git version)'
arch=('x86_64' 'aarch64')
url='https://github.com/birdayz/kaf'
license=('Apache-2.0')
depends=('glibc' 'gcc-libs')
makedepends=('git' 'cargo')
provides=('kaf')
conflicts=('kaf' 'kaf-bin')
options=('!lto' '!debug')
source=("kaf::git+$url.git")
sha256sums=('SKIP')

pkgver() {
  cd kaf
  # 1.0.0.r12.gabcdef0 from the latest tag; without tags: version of the crate + commit count.
  if tag=$(git describe --long --tags --abbrev=7 2> /dev/null); then
    printf '%s' "$tag" | sed 's/^v//;s/\([^-]*-g\)/r\1/;s/-/./g'
  else
    printf '%s.r%s.g%s' "$(sed -n 's/^version = "\(.*\)"/\1/p' Cargo.toml | head -1 | tr - _)" \
      "$(git rev-list --count HEAD)" "$(git rev-parse --short=7 HEAD)"
  fi
}

prepare() {
  cd kaf
  export RUSTUP_TOOLCHAIN=stable
  cargo fetch --locked --target "$(rustc -vV | sed -n 's/host: //p')"
}

build() {
  cd kaf
  export RUSTUP_TOOLCHAIN=stable CARGO_TARGET_DIR=target
  cargo build --frozen --release -p kaf
  ./target/release/kaf generate man target/assets/man
  ./target/release/kaf generate completions target/assets/completions
}

check() {
  cd kaf
  ./target/release/kaf --version > /dev/null
}

package() {
  cd kaf
  install -Dm755 target/release/kaf "$pkgdir/usr/bin/kaf"
  ln -s kaf "$pkgdir/usr/bin/kubectl-kaf"
  install -Dm644 LICENSE "$pkgdir/usr/share/licenses/$pkgname/LICENSE"
  for page in target/assets/man/*.1; do
    install -Dm644 "$page" "$pkgdir/usr/share/man/man1/$(basename "$page")"
  done
  install -Dm644 target/assets/completions/kaf.bash "$pkgdir/usr/share/bash-completion/completions/kaf"
  install -Dm644 target/assets/completions/_kaf "$pkgdir/usr/share/zsh/site-functions/_kaf"
  install -Dm644 target/assets/completions/kaf.fish "$pkgdir/usr/share/fish/vendor_completions.d/kaf.fish"
}
