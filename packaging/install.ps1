# Installs the kaf release binary on Windows.
#
#   irm https://github.com/birdayz/kaf/releases/latest/download/kaf-installer.ps1 | iex
#
# Environment:
#   KAF_VERSION      release tag to install, e.g. v2.0.0 (default: the latest release)
#   KAF_INSTALL_DIR  where to put kaf.exe (default: %LOCALAPPDATA%\Programs\kaf)
#   KAF_BASE_URL     where the archive and SHA256SUMS are (default: the GitHub release)
$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'

$repo = 'birdayz/kaf'
$tag = $env:KAF_VERSION
if (-not $tag) {
    $latest = Invoke-WebRequest -Uri "https://github.com/$repo/releases/latest" -MaximumRedirection 0 -ErrorAction SilentlyContinue -SkipHttpErrorCheck
    $location = [string]$latest.Headers['Location']
    if (-not $location) { throw 'kaf installer: cannot find the latest release; set KAF_VERSION' }
    $tag = ($location -split '/')[-1]
}
if ($tag -notmatch '^v\d') { throw "kaf installer: bad release tag '$tag' (expected e.g. v2.0.0)" }

$base = if ($env:KAF_BASE_URL) { $env:KAF_BASE_URL } else { "https://github.com/$repo/releases/download/$tag" }
$name = "kaf_${tag}_windows_amd64.zip"
$dir = if ($env:KAF_INSTALL_DIR) { $env:KAF_INSTALL_DIR } else { Join-Path $env:LOCALAPPDATA 'Programs\kaf' }

$tmp = Join-Path ([System.IO.Path]::GetTempPath()) ("kaf-" + [guid]::NewGuid())
New-Item -ItemType Directory -Path $tmp | Out-Null
try {
    Write-Host "Downloading kaf $tag for windows/amd64"
    Invoke-WebRequest -Uri "$base/$name" -OutFile (Join-Path $tmp $name)
    Invoke-WebRequest -Uri "$base/SHA256SUMS" -OutFile (Join-Path $tmp 'SHA256SUMS')

    $line = Get-Content (Join-Path $tmp 'SHA256SUMS') | Where-Object { $_ -match "  $([regex]::Escape($name))$" } | Select-Object -First 1
    if (-not $line) { throw "kaf installer: SHA256SUMS has no entry for $name" }
    $want = ($line -split '\s+')[0]
    $got = (Get-FileHash -Algorithm SHA256 (Join-Path $tmp $name)).Hash.ToLower()
    if ($want -ne $got) { throw "kaf installer: checksum mismatch for $name (expected $want, got $got)" }

    Expand-Archive -Path (Join-Path $tmp $name) -DestinationPath $tmp -Force
    New-Item -ItemType Directory -Path $dir -Force | Out-Null
    Copy-Item (Join-Path $tmp 'kaf.exe') (Join-Path $dir 'kaf.exe') -Force
} finally {
    Remove-Item -Recurse -Force $tmp -ErrorAction SilentlyContinue
}

$userPath = [Environment]::GetEnvironmentVariable('Path', 'User')
if (($userPath -split ';') -notcontains $dir) {
    [Environment]::SetEnvironmentVariable('Path', "$userPath;$dir", 'User')
    Write-Host "Added $dir to your PATH; open a new terminal to use kaf."
}
Write-Host "Installed $(& (Join-Path $dir 'kaf.exe') --version) to $dir"
Write-Host 'Next: kaf topics   (local broker on localhost:9092, no config needed)'
