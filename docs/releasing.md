# Releasing kaf

A tag push builds the artifacts and **drafts** a GitHub release. Publishing the draft
triggers the package channels.
For the checks that run on every change see [ci.md](ci.md).

## Artifacts

| What | Platform | Archive / file |
|---|---|---|
| `kaf` | Linux x86_64 (`x86_64-unknown-linux-musl`, static) | `kaf_vX.Y.Z_linux_amd64.tar.gz` |
| `kaf` | Linux aarch64 (`aarch64-unknown-linux-musl`, static) | `kaf_vX.Y.Z_linux_arm64.tar.gz` |
| `kaf` | macOS, universal (`lipo` of x86_64 and aarch64) | `kaf_vX.Y.Z_darwin_universal.tar.gz` |
| `kaf` | Windows x86_64 (`x86_64-pc-windows-msvc`, static CRT) | `kaf_vX.Y.Z_windows_amd64.zip` |
| desktop app | Linux x86_64 | `kaf-desktop_vX.Y.Z_linux_amd64.AppImage` |
| desktop app | macOS, universal | `kaf-desktop_vX.Y.Z_darwin_universal.dmg` (contains `Kaf.app`) |
| desktop app | menu entry and icon (for the AUR package and `install.sh`) | `kaf-desktop_vX.Y.Z.desktop`, `kaf-desktop_vX.Y.Z.png` |
| checksums | | `SHA256SUMS` and its Sigstore bundle `SHA256SUMS.sigstore.json` |
| installers | | `kaf-installer.sh`, `kaf-installer.ps1` |
| package files | rendered for this release | `kaf.rb` (Homebrew formula), `kaf-desktop.rb` (cask), `kaf-bin.PKGBUILD`, `kaf-desktop-bin.PKGBUILD`, `kaf.yaml` (Krew) |

Every CLI archive is flat: `kaf` (`kaf.exe`), `LICENSE`, `README.md`, `man/*.1` and `completions/`
(`kaf.bash`, `_kaf`, `kaf.fish`, `_kaf.ps1`, `kaf.elv`). The names and layout are what Krew,
Homebrew, the AUR packages, `cargo binstall` and the install scripts expect; `xtask` has a test that
the templates and `packaging/install.sh` agree with it. Change them in all places or none.
The archived README links to the user guide on GitHub at the release tag.

Every release requires both desktop packages, but the CLI archive stays independent
of the app and its graphics libraries. `kaf-installer.sh` installs only the CLI by default.
Use `--desktop` to install both, or `--desktop --no-cli` for just the app. With both installed,
`kaf desktop` launches the app; `kaf desktop --synthetic` opens sample data.
Windows on ARM and a Windows desktop app are not built.

### The CLI binaries

Built with `cargo build --release --locked -p kaf`: the workspace release profile (size-optimized
dependencies, speed-optimized data path, thin LTO, unwinding panics), the vendored krafka
(`vendor/krafka` through `[patch.crates-io]`), mimalloc on musl, and for musl `-C link-arg=-s`
(strip at link time). The workflow smoke-tests each binary and checks that the Linux ones are static.
There is deliberately **no dependency cache** in `release.yml`: a poisoned cache must not reach a
release binary.

### The desktop app

Both packages build the GPUI app (Cargo package and binary `kaf-app-gpui`) and install the
executable as `kaf-desktop`.

- **AppImage** (`packaging/desktop/linux/`): compiled in an `ubuntu:22.04` container (glibc 2.35),
  then packed with a pinned `appimagetool`. It bundles xcb and xkbcommon and uses the host's libc,
  GPU stack (Vulkan loader, EGL/GL, DRM), Wayland, fontconfig/freetype and gcc/C++ runtimes.
  Bundling an older Wayland client can prevent the host's Vulkan driver from loading, even on X11.
  `check-appimage.sh` verifies the layout, checks the icons against `assets/brand` and requires
  `Exec`, `Icon` and `StartupWMClass` to match the app ID, `kaf-desktop`. It checks the glibc floor
  of every shipped binary, rejects bundled system libraries (including Wayland) and checks that
  every bundled library resolves. Packaging and Release then run the extracted `AppRun` on
  Ubuntu 26.04 with Xvfb and software Vulkan to check first paint and error exits.
- **Kaf.app / dmg** (`packaging/desktop/macos/`): universal binary, `Info.plist`, `kaf.icns` made from
  `assets/brand/icon-*.png` with `iconutil`, and a dmg with an Applications link. The installer copies
  `Kaf.app` to `~/Applications`; the Homebrew cask defaults to `/Applications`.
  The macOS release job checks both architectures, mounts the dmg read-only and compares the
  executable, plist, license and icon with the built app. It also checks the Applications link.

#### Signing the macOS app

Signing requires an Apple Developer ID and the following repository secrets. On a tag push,
`desktop-macos` imports the certificate into a temporary keychain, signs the binary and the app
with the hardened runtime, signs the dmg, and notarizes and staples it when the notarization
credentials are present:

| Secret | Content |
|---|---|
| `APPLE_CERTIFICATE` | the "Developer ID Application" certificate with its key, exported as .p12 and base64-encoded |
| `APPLE_CERTIFICATE_PASSWORD` | the .p12 password |
| `APPLE_SIGNING_IDENTITY` | e.g. `Developer ID Application: Your Name (TEAMID)` |
| `APPLE_ID`, `APPLE_TEAM_ID`, `APPLE_APP_PASSWORD` | notarytool: Apple ID, team ID, app-specific password |

Without `APPLE_SIGNING_IDENTITY` the build is unsigned and the log says so. Once releases are notarized,
remove the quarantine warning from the cask and installer. The AppImage has no embedded signature;
its checksum is covered by the signature of `SHA256SUMS`.

## Verifying a download

`SHA256SUMS` lists the CLI archives, AppImage, dmg, desktop entry and icon. On a tag push,
Sigstore signs the file using the workflow's OIDC identity. Every listed artifact gets a GitHub
build-provenance attestation (SLSA):

```sh
sha256sum --check --ignore-missing SHA256SUMS
cosign verify-blob --bundle SHA256SUMS.sigstore.json \
  --certificate-identity-regexp '^https://github.com/birdayz/kaf/.github/workflows/release.yml@refs/tags/v' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com SHA256SUMS
gh attestation verify kaf_vX.Y.Z_linux_amd64.tar.gz --repo birdayz/kaf
```

`kaf-installer.sh` always checks the checksums, and the signature too when `cosign` is installed
(`--require-signature` makes that mandatory). The container image is signed with cosign as well:
`cosign verify ghcr.io/birdayz/kaf:X.Y.Z --certificate-identity-regexp '^https://github.com/birdayz/kaf/.github/workflows/publish.yml@' --certificate-oidc-issuer https://token.actions.githubusercontent.com`.

### Scripted installs

The [quick install](../README.md#install) is for an interactive terminal. For Bash scripts
and CI, enable `pipefail` so a failed download fails the pipeline even if `sh` receives
no input. Check the exit status before continuing.

```bash
set -eo pipefail
curl -fsSL https://github.com/birdayz/kaf/releases/latest/download/kaf-installer.sh | sh
```

## Cutting a release

1. On a release branch based on `master`, set `workspace.package.version` in `Cargo.toml` to
   `X.Y.Z`, refresh `Cargo.lock` with `cargo check` and move the `[Unreleased]` notes in
   `CHANGELOG.md` under `## [X.Y.Z] - DATE`. For stable releases, update the
   [Windows ZIP instructions](user-guide.md#windows-zip-installation) (both links and the ZIP
   filename) and the expected ZIP command in [the browser tests](../site/test.py).
2. Open a pull request. Wait for review, CI, Packaging and the Pages build to pass. Tag the
   reviewed PR head: `git tag vX.Y.Z <reviewed-commit> && git push origin vX.Y.Z`. Keep the
   PR open until publication: merging to `master` deploys the guide, but a draft’s assets
   are not public.
3. `.github/workflows/release.yml`: `plan` checks that the tag, CLI and desktop versions and changelog agree;
   `build` ×4, `desktop-linux` and `desktop-macos` build and check the artifacts. The Windows job installs
   the CLI ZIP with PowerShell 5.1 and 7. The Linux desktop job launches the packaged app.
   The macOS desktop job mounts the dmg and checks the app.
   `release` renders `SHA256SUMS` and the package files (`xtask render`), checks `kaf.yaml` against the
   tag and checksums, then signs, attests and drafts the
   release with the changelog section plus the verification snippet as notes. Versions with a `-`
   (`1.0.0-rc.1`) are marked pre-release.
4. Check the draft: download an archive, run `kaf --version` and `man ./man/kaf.1`, inspect the AppImage
   (`./kaf-desktop_*.AppImage --appimage-extract`) and open the dmg on a Mac. Test `kaf desktop --synthetic`
   with the corresponding app installed and check the logo in the window and launcher, then publish the draft.
5. `.github/workflows/publish.yml` runs on publish: container image to `ghcr.io/birdayz/kaf` (multi-arch,
   SBOM and provenance, signed; tags `X.Y.Z`, `X.Y`, `X`), Homebrew formula and cask pushed to
   `birdayz/homebrew-kaf`, `kaf-bin`, `kaf-desktop-bin` and `kaf-git` to the AUR (the deploy action runs
   `makepkg --printsrcinfo`, so `.SRCINFO` is generated from the pushed PKGBUILD). The plugin author must
   [submit the first Krew manifest](krew.md#packaging). Once it is indexed, the Krew bot
   opens an update pull request for each stable release. Pre-releases only get the image.
6. Once the release is public, verify the [downloads](#channels) from the tagged guide.
   Merge the reviewed release PR with a merge commit so the tag stays in the history of
   `master`. Check the deployed guide after Pages finishes.

Running `release.yml` by hand (Actions → Release → Run workflow) is a dry run, even on a tag:
it builds and renders, uploads everything as a workflow artifact, and signs and publishes nothing.
Both dry runs and tag builds test the built Windows ZIP and user PATH on a disposable hosted runner.
The regular Packaging workflow also tests the installers against a fake release, including Windows
registry behavior, without building the release ZIP.

Secrets, once: `HOMEBREW_TAP_GITHUB_TOKEN` (push access to `birdayz/homebrew-kaf`), `AUR_KEY` (the AUR
account that maintains the three packages) and, optionally, the Apple secrets above. The Krew bot, the image
and the signatures use the workflow token and OIDC.

## AUR: one-time setup and first push

`publish.yml` updates the three packages (`kaf-bin`, `kaf-desktop-bin`, `kaf-git`) on every stable release, including
the first push for unclaimed names. The publishing account must maintain any existing packages.

1. **Account.** Register at <https://aur.archlinux.org/register>.
2. **Key.** Make a key just for the bot: `ssh-keygen -t ed25519 -C "kaf release bot" -f aur_kaf -N ""`. Paste
   `aur_kaf.pub` into *My Account → SSH Public Key* on the AUR. Add the private key (`aur_kaf`, the whole
   file) as the repository secret `AUR_KEY`; delete the local copy of it.
3. **Package ownership.** Check the maintainer of each existing package, including
   [`kaf-bin`](https://aur.archlinux.org/packages/kaf-bin). If necessary, request co-maintainer
   access or adoption. Update the existing package with a higher version to preserve its history
   and upgrade path. The first push creates an unclaimed package.
4. **Manual fallback** if a package did not publish. After the release is public, on a machine
   with `makepkg` and your key, run the following for the affected package only:

   ```sh
   (
     set -e
     tag=v1.0.0
     pkg=kaf-bin   # or kaf-desktop-bin, kaf-git
     git clone "ssh://aur@aur.archlinux.org/$pkg.git"   # an empty repository is expected for new packages
     cd "$pkg"
     case $pkg in
       kaf-git) curl -fsSL https://raw.githubusercontent.com/birdayz/kaf/$tag/packaging/aur/kaf-git/PKGBUILD -o PKGBUILD ;;
       *)       gh release download $tag --repo birdayz/kaf --pattern "$pkg.PKGBUILD" --output PKGBUILD --clobber ;;
     esac
     makepkg --printsrcinfo > .SRCINFO
     namcap PKGBUILD                      # no E: lines
     git add PKGBUILD .SRCINFO
     git commit -m "kaf $tag"
     git push origin HEAD:master
   )
   ```

   Then check `https://aur.archlinux.org/packages/<pkg>` and `yay -S <pkg>` in a clean container.
5. If the AUR rejects a push, check package ownership and the remote history before retrying.

Before publication, `packaging.yml` renders the PKGBUILDs, runs `makepkg --printsrcinfo` and
`namcap` on all three, **builds `kaf-git` from the checkout** and builds, installs and runs `kaf-bin` and
`kaf-desktop-bin` from a locally served fake release (`scripts/ci/test-aur-bin.sh`). Run the latter yourself
with `KAF=target/x86_64-unknown-linux-musl/debug/kaf scripts/ci/test-aur-bin.sh`.

## Channels

Packaging also updates a local Git tap and loads the formula and cask with Homebrew on macOS.
It compares the rendered Krew manifest with the pinned bot’s output, installs a local fixture
with Krew and runs the plugin. On Windows it tests the [ZIP instructions](user-guide.md#windows-zip-installation) under Restricted
execution policy in both PowerShell versions. None of these checks publishes a package.

After publishing a stable release, test the [CLI](../README.md#install) and
[desktop](gui-spikes/gpui.md#run-it) commands against the public downloads. They use
`releases/latest/download`. The homepage copies the Linux and macOS command from the README.
Verify the ZIP and checksum links in the [user guide](user-guide.md#windows-zip-installation).
[Rebuild and test the site](ci.md#documentation-site) to check the copy buttons.
For prereleases, use versioned URLs and pass the tag with `--version` or `-Version`.

| Channel | Source | Notes |
|---|---|---|
| install script | `packaging/install.sh` / `install.ps1` (release assets `kaf-installer.*`) | options: `--version`, `--install-dir`, `--desktop`, `--no-cli`, `--kubectl-plugin`, `--require-signature`, `--uninstall`; tested against a fake release in Packaging |
| Homebrew | `packaging/homebrew/kaf.rb.in` (formula), `kaf-desktop.rb.in` (cask) | tap `birdayz/homebrew-kaf`; installs man pages, completions and the `kubectl-kaf` link |
| AUR `kaf-bin` | `packaging/aur/kaf-bin.PKGBUILD.in` | the release archives |
| AUR `kaf-desktop-bin` | `packaging/aur/kaf-desktop-bin.PKGBUILD.in` | unpacks the AppImage into `/usr/lib/kaf-desktop` and uses the system libraries (see its `depends`) |
| AUR `kaf-git` | `packaging/aur/kaf-git/PKGBUILD` | builds the default branch from source; `pkgver()` from `git describe` |
| Krew | `packaging/krew/kaf.yaml` | `xtask` renders `kaf.yaml` for the release; the bot proposes updates only after [initial submission and indexing](krew.md#packaging) |
| container | `Dockerfile` | below |
| `cargo binstall` | `[package.metadata.binstall]` in `crates/kaf-cli/Cargo.toml` | the archives above |

`cargo install kaf` from crates.io is not possible: the workspace crates are internal
(`publish = false`, RFC 0001 open question 5). Supported: `cargo install --git https://github.com/birdayz/kaf
--tag vX.Y.Z --locked kaf`, `cargo binstall kaf --git https://github.com/birdayz/kaf`, and
`cargo install --path crates/kaf-cli --locked` in a checkout.

### Container image

`Dockerfile`: a static musl binary on `gcr.io/distroless/static-debian12:nonroot` (CA certificates, user
`nonroot` 65532, home `/home/nonroot`, no shell), entrypoint `kaf`. `--target prebuilt` packs
`dist/linux_<arch>/kaf` (the release path: the image carries the very binaries of the archives); the default
target compiles from source in `rust:1-alpine` with the same flags as `release.yml`. OS keychain secrets
(`keyring:`) do not exist in the image; use `env:` references or mount a config:
`docker run --rm -v ~/.kaf:/home/nonroot/.kaf ghcr.io/birdayz/kaf topics`.

## Building the pieces locally

```sh
# Static Linux binary (needs the musl target and musl-gcc)
cargo build --release --locked --target x86_64-unknown-linux-musl -p kaf

# Archive of a platform (man pages and completions come from the binary itself)
cargo run -p xtask -- package --tag v1.0.0 --target x86_64-unknown-linux-musl \
    --bin target/x86_64-unknown-linux-musl/release/kaf --out dist

# For a full release, put the four CLI archives, AppImage and dmg in dist/.
# Local renders can omit desktop artifacts and their corresponding package files.
cargo run -p xtask -- render --tag v1.0.0 --dist dist --out dist
# ...or only to check the templates (zero checksums for what is missing):
cargo run -p xtask -- render --tag v0.0.0-test --dist /tmp/d --out /tmp/r --placeholder

# Krew on Linux amd64 (Go 1.23+, curl and Python with PyYAML).
# Only --prepare needs the network once xtask is built.
cargo build --locked -p xtask
bash scripts/ci/test-krew.sh --prepare target/krew-tools
bash scripts/ci/test-krew.sh target/debug/xtask target/krew-tools

# The installers against a fake release on localhost
scripts/ci/test-install.sh && scripts/ci/test-install-ps1.sh

# The AppImage (needs docker; builds the desktop crate in ubuntu:22.04)
docker run --rm -v "$PWD:/src" -w /src -e TAG=v0.0.0-dev ubuntu:22.04 packaging/desktop/linux/build-in-container.sh
packaging/desktop/linux/check-appimage.sh dist/kaf-desktop_v0.0.0-dev_linux_amd64.AppImage

# Container image, from source and from dist/linux_<arch>/kaf
docker build -t kaf:test . && docker build --target prebuilt -t kaf:prebuilt .
```

`kaf generate man DIR` and `kaf generate completions DIR` (hidden commands) are what `xtask` calls to
fill the archives; they generate from the same command tree as `--help`, so pages and scripts cannot drift.

## Why not cargo-dist

cargo-dist (RFC 0001's original plan) was considered but not used; a hand-written workflow plus a small
`xtask` won because:

- The archive names and layout are fixed by the Krew manifest (`kaf_<tag>_<os>_<arch>`, flat, `kaf` +
  `LICENSE` at the top) and by the AUR packages; cargo-dist's naming would need a rename step or a second
  set of manifests.
- Man pages and completions generated from the binary have to go into every archive, the macOS universal
  binary needs a `lipo` step, and the desktop app (AppImage in an old-glibc container, dmg) is not a
  cargo-dist artifact at all. Each is a place where a generated, version-pinned workflow gets harder to
  read than the YAML here.
- The hand-written workflow calls scripts and `xtask` commands that can be run independently of
  a tag or draft release. That makes template rendering, installer fixtures, and containerized AUR
  builds reproducible locally.
- The cost is that we maintain the matrix and the scripts ourselves. If that becomes a burden, switching is
  mechanical: `dist init`, point `include` at the xtask output, and drop `release.yml`.
