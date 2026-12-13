#!/usr/bin/env bash
set -euo pipefail

if [[ $# != 2 ]]; then
  echo 'Usage: test-update-tap.sh RENDERED_DIR RELEASE_TAG' >&2
  exit 2
fi
rendered=$(cd -- "$1" && pwd -P)
tag=$2
script_dir=$(cd -- "$(dirname -- "$0")" && pwd -P)
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
tmp=$(cd -- "$tmp" && pwd -P)
unset GIT_DIR GIT_WORK_TREE GIT_COMMON_DIR GIT_INDEX_FILE GIT_CONFIG_COUNT GIT_CONFIG_PARAMETERS
export GIT_CONFIG_GLOBAL="$tmp/gitconfig" GIT_CONFIG_NOSYSTEM=1 GIT_ALLOW_PROTOCOL=file
export GIT_TERMINAL_PROMPT=0

mirror="$tmp/mirror.git"
seed="$tmp/seed"
tap="$tmp/tap"
git init --quiet --bare --initial-branch=main "$mirror"
git init --quiet --initial-branch=main "$seed"
printf '# old Go formula\n' > "$seed/kaf.rb"
printf 'unchanged\n' > "$seed/README.md"
git -C "$seed" add -- kaf.rb README.md
git -C "$seed" -c user.name=Tests -c user.email=tests@example.invalid commit -qm seed
git -C "$seed" push "$mirror" main
git clone --quiet "$mirror" "$tap"

update() {
  bash "$script_dir/update-tap.sh" "$tap" "$1" "$tag"
}
update "$rendered"
git --git-dir="$mirror" show HEAD:kaf.rb | cmp - "$rendered/kaf.rb"
git --git-dir="$mirror" show HEAD:Casks/kaf-desktop.rb | cmp - "$rendered/kaf-desktop.rb"
[[ $(git --git-dir="$mirror" diff-tree --no-commit-id --name-status -r HEAD) == $'A\tCasks/kaf-desktop.rb\nM\tkaf.rb' ]]
[[ $(git --git-dir="$mirror" log -1 --format=%s) == "kaf $tag" ]]
published=$(git --git-dir="$mirror" rev-parse HEAD)
[[ $(git -C "$tap" rev-parse HEAD) == "$published" ]]
noop=$(update "$rendered")
[[ "$noop" == 'tap already up to date' ]]
[[ $(git -C "$tap" rev-parse HEAD) == "$published" ]]
[[ $(git --git-dir="$mirror" rev-parse HEAD) == "$published" ]]

# Do not commit unrelated changes waiting in the index.
printf 'unrelated staged change\n' >> "$tap/README.md"
git -C "$tap" add -- README.md
if update "$rendered" > "$tmp/update.log" 2>&1; then
  cat "$tmp/update.log" >&2
  echo 'Tap update incorrectly accepted a dirty checkout.' >&2
  exit 1
fi
grep -Fx 'The tap checkout has tracked changes; use a clean checkout.' "$tmp/update.log"
[[ $(git -C "$tap" diff --cached --name-only) == README.md ]]
[[ $(git --git-dir="$mirror" rev-parse HEAD) == "$published" ]]
git -C "$tap" restore --source=HEAD --staged --worktree -- README.md

# A hook failure must not look like the successful no-op above.
mkdir -p "$tmp/hooks" "$tmp/next"
cp -- "$rendered/kaf.rb" "$rendered/kaf-desktop.rb" "$tmp/next/"
printf '\n# changed for the failing commit\n' >> "$tmp/next/kaf.rb"
printf '#!/bin/sh\necho "tap test rejected commit" >&2\nexit 1\n' > "$tmp/hooks/pre-commit"
chmod +x "$tmp/hooks/pre-commit"
git -C "$tap" config core.hooksPath "$tmp/hooks"
if update "$tmp/next" > "$tmp/update.log" 2>&1; then
  cat "$tmp/update.log" >&2
  echo 'Tap update incorrectly succeeded after a commit failure.' >&2
  exit 1
fi
grep -Fx 'tap test rejected commit' "$tmp/update.log"
[[ $(git -C "$tap" rev-parse HEAD) == "$published" ]]
[[ $(git --git-dir="$mirror" rev-parse HEAD) == "$published" ]]

if [[ $(uname -s) == Darwin ]]; then
  # Copy only the Brew checkout and its existing Ruby runtime. Never tap into
  # the runner's installed Brew or let Homebrew download runtime dependencies.
  brew_source=$(brew --repository)
  prefix="$tmp/brew"
  vendor=Library/Homebrew/vendor
  if [[ ! -x "$brew_source/$vendor/portable-ruby/current/bin/ruby" ]]; then
    echo 'The macOS tap test requires preinstalled Homebrew Portable Ruby.' >&2
    exit 1
  fi
  git clone --quiet --local "$brew_source" "$prefix"
  cp -R "$brew_source/$vendor/portable-ruby" "$prefix/$vendor/"
  mkdir -p "$prefix/Library/Taps/birdayz" "$tmp/home" "$tmp/runtime" "$tmp/cache"
  git clone --quiet "$mirror" "$prefix/Library/Taps/birdayz/homebrew-kaf"

  isolated_brew() {
    env -i PATH=/usr/bin:/bin:/usr/sbin:/sbin HOME="$tmp/home" USER="$(id -un)" \
      TMPDIR="$tmp/runtime" HOMEBREW_TEMP="$tmp/runtime" HOMEBREW_CACHE="$tmp/cache" \
      HOMEBREW_NO_AUTO_UPDATE=1 HOMEBREW_NO_ANALYTICS=1 HOMEBREW_NO_INSTALL_FROM_API=1 \
      HOMEBREW_NO_GITHUB_API=1 HOMEBREW_NO_BOOTSNAP=1 HOMEBREW_FORCE_VENDOR_RUBY=1 \
      GIT_CONFIG_NOSYSTEM=1 GIT_ALLOW_PROTOCOL=file \
      /usr/bin/sandbox-exec -p '(version 1)(allow default)(deny network*)' "$prefix/bin/brew" "$@"
  }
  if [[ -f "$prefix/Library/Homebrew/cmd/trust.rb" ]]; then
    isolated_brew trust --formula birdayz/kaf/kaf
    isolated_brew trust --cask birdayz/kaf/kaf-desktop
  fi
  isolated_brew info --formula --json=v2 birdayz/kaf/kaf > "$tmp/formula.json"
  isolated_brew info --cask --json=v2 birdayz/kaf/kaf-desktop > "$tmp/cask.json"
  /usr/bin/ruby -rjson -e '
    tag, formula, cask = ARGV
    cli = JSON.parse(File.read(formula)).fetch("formulae").fetch(0)
    gui = JSON.parse(File.read(cask)).fetch("casks").fetch(0)
    version = tag.delete_prefix("v")
    release = "https://github.com/birdayz/kaf/releases/download/#{tag}"
    abort "Homebrew did not discover the rendered kaf formula" unless
      cli.fetch("full_name") == "birdayz/kaf/kaf" && cli.dig("versions", "stable") == version &&
      cli.dig("urls", "stable", "url") == "#{release}/kaf_#{tag}_darwin_universal.tar.gz"
    abort "Homebrew did not discover the rendered kaf-desktop cask" unless
      gui.fetch("tap") == "birdayz/kaf" && gui.fetch("version") == version &&
      gui.fetch("url") == "#{release}/kaf-desktop_#{tag}_darwin_universal.dmg"
  ' "$tag" "$tmp/formula.json" "$tmp/cask.json"
fi
