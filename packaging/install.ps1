<#
.SYNOPSIS
Installs kaf from a GitHub release (Windows x86_64).

.DESCRIPTION
  irm https://github.com/birdayz/kaf/releases/latest/download/kaf-installer.ps1 | iex

With options, run it as a script block:

  & ([scriptblock]::Create((irm https://github.com/birdayz/kaf/releases/latest/download/kaf-installer.ps1))) -Version v1.0.0

Every download is verified against the release's SHA256SUMS; if cosign is installed the
signature of SHA256SUMS is verified too. The options can also be set with the environment
variables KAF_VERSION, KAF_INSTALL_DIR and KAF_BASE_URL (where the release files are; for
mirrors and tests).

.PARAMETER Version
Release to install, e.g. v1.0.0 (default: the latest release).

.PARAMETER InstallDir
Where to put kaf.exe (default: %LOCALAPPDATA%\Programs\kaf, which is added to your user PATH).

.PARAMETER Desktop
The desktop app is not built for Windows yet; the switch is accepted and says so.

.PARAMETER RequireSignature
Fail unless the signature of SHA256SUMS was verified (needs cosign).

.PARAMETER Uninstall
Remove kaf.exe and the PATH entry. Your clusters in %USERPROFILE%\.kaf\config are kept.
#>
param(
    [string]$Version = $env:KAF_VERSION,
    [string]$InstallDir = $env:KAF_INSTALL_DIR,
    [switch]$Desktop,
    [switch]$RequireSignature,
    [switch]$Uninstall
)

$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'

$repo = 'birdayz/kaf'
$signerIdentity = "^https://github.com/$repo/.github/workflows/release.yml@refs/tags/v"
$signerIssuer = 'https://token.actions.githubusercontent.com'

function Fail([string]$message) { throw "kaf installer: $message" }

if (-not $InstallDir) {
    $localAppData = if ($env:LOCALAPPDATA) { $env:LOCALAPPDATA } else { Join-Path $HOME 'AppData/Local' }
    $InstallDir = Join-Path $localAppData 'Programs/kaf'
}
if ($InstallDir.Contains(';')) { Fail 'choose an install directory without semicolons for PATH' }
$exe = Join-Path $InstallDir 'kaf.exe'

# Preserve the original separators and literal %VARIABLE% references. The
# Environment API expands REG_EXPAND_SZ when reading and writes REG_SZ.
function Update-UserPath([switch]$Remove) {
    if ([Environment]::OSVersion.Platform -ne 'Win32NT') { return }
    $key = [Microsoft.Win32.Registry]::CurrentUser.CreateSubKey('Environment')
    try {
        $raw = $key.GetValue('Path', $null, 'DoNotExpandEnvironmentNames')
        $kind = if ($null -eq $raw) { 'ExpandString' } else { $key.GetValueKind('Path') }
        if ($kind -notin 'String', 'ExpandString') { Fail 'unexpected user PATH registry type' }
        $entries = [string]$raw -split ';'
        if ($Remove) {
            if ($entries -notcontains $InstallDir) { return }
            $remaining = @($entries | Where-Object { $_ -ne $InstallDir })
            $value = $remaining -join ';'
        } else {
            if ($entries -contains $InstallDir) { return }
            $value = if ($null -ne $raw) { "$raw;$InstallDir" } else { $InstallDir }
        }
        # Notify Explorer so new terminals see the change without a new login.
        if (-not ('Kaf.Setup' -as [type])) {
            Add-Type -Namespace Kaf -Name Setup -MemberDefinition @'
[System.Runtime.InteropServices.DllImport("user32.dll", CharSet = System.Runtime.InteropServices.CharSet.Unicode)]
public static extern System.IntPtr SendMessageTimeout(System.IntPtr window, uint message, System.IntPtr param,
    string setting, uint flags, uint timeout, out System.IntPtr result);
'@
        }
        if ($Remove -and $remaining.Count -eq 0) {
            $key.DeleteValue('Path')
        } else {
            $key.SetValue('Path', $value, $kind)
        }
    } finally { $key.Dispose() }
    $result = [IntPtr]::Zero
    [void][Kaf.Setup]::SendMessageTimeout([IntPtr]0xffff, 0x1a, [IntPtr]::Zero, 'Environment', 2, 5000, [ref]$result)
    if (-not $Remove) { Write-Host "Added $InstallDir to your PATH; open a new terminal to use kaf." }
}

if ($Uninstall) {
    if (Test-Path $exe) { Remove-Item -Force $exe; Write-Host "removed $exe" }
    Update-UserPath -Remove
    Write-Host 'Your clusters in ~/.kaf/config were left alone.'
    return
}

if ($Desktop) {
    Write-Warning 'The kaf desktop app is not built for Windows yet; installing the command line tool only.'
}

if (-not $Version) {
    # Read the redirect directly. Invoke-WebRequest handles redirects and
    # exceptions differently in Windows PowerShell 5.1 and PowerShell 7.
    $latestUrl = if ($env:KAF_LATEST_URL) { $env:KAF_LATEST_URL } else { "https://github.com/$repo/releases/latest" }
    Add-Type -AssemblyName System.Net.Http
    $handler = [System.Net.Http.HttpClientHandler]::new()
    $handler.AllowAutoRedirect = $false
    $client = [System.Net.Http.HttpClient]::new($handler)
    $response = $null
    try {
        $response = $client.GetAsync($latestUrl).GetAwaiter().GetResult()
        $location = [string]$response.Headers.Location
    } finally {
        if ($response) { $response.Dispose() }
        $client.Dispose()
    }
    if (-not $location) { Fail 'cannot find the latest release; use -Version' }
    $Version = ($location -split '/')[-1]
}
$tag = if ($Version -match '^\d') { "v$Version" } else { $Version }
if ($tag -cnotmatch '^v[0-9][0-9A-Za-z.+-]*$') { Fail "bad release tag '$tag' (expected e.g. v1.0.0)" }

$base = if ($env:KAF_BASE_URL) { $env:KAF_BASE_URL } else { "https://github.com/$repo/releases/download/$tag" }
$name = "kaf_${tag}_windows_amd64.zip"

$tmp = Join-Path ([System.IO.Path]::GetTempPath()) ("kaf-" + [guid]::NewGuid())
New-Item -ItemType Directory -Path $tmp | Out-Null
try {
    Write-Host "kaf $tag for windows/amd64"
    Invoke-WebRequest -UseBasicParsing -Uri "$base/SHA256SUMS" -OutFile (Join-Path $tmp 'SHA256SUMS')

    # Signature of SHA256SUMS (keyless Sigstore bundle written by the release workflow).
    $signature = 'skipped'
    if (Get-Command cosign -ErrorAction SilentlyContinue) {
        $haveBundle = $false
        try {
            Invoke-WebRequest -UseBasicParsing -Uri "$base/SHA256SUMS.sigstore.json" -OutFile (Join-Path $tmp 'SHA256SUMS.sigstore.json')
            $haveBundle = $true
        } catch {
            # Only a missing bundle is optional. Don't downgrade a transport
            # error or a server failure to an unsigned installation.
            if ([int]$_.Exception.Response.StatusCode -ne 404) { throw }
        }
        if ($haveBundle) {
            & cosign verify-blob --bundle (Join-Path $tmp 'SHA256SUMS.sigstore.json') `
                --certificate-identity-regexp $signerIdentity --certificate-oidc-issuer $signerIssuer `
                (Join-Path $tmp 'SHA256SUMS') *> $null
            if ($LASTEXITCODE -ne 0) { Fail "the signature of SHA256SUMS does not verify (is this really a release of $repo?)" }
            $signature = 'verified'
        }
    }
    if ($signature -eq 'skipped' -and $RequireSignature) {
        Fail '-RequireSignature: cosign is missing or the release has no SHA256SUMS.sigstore.json'
    }
    Write-Host "signature: $signature"

    Write-Host "Downloading $name"
    Invoke-WebRequest -UseBasicParsing -Uri "$base/$name" -OutFile (Join-Path $tmp $name)
    $line = Get-Content (Join-Path $tmp 'SHA256SUMS') | Where-Object { $_ -match "^[0-9a-fA-F]{64} [ *]$([regex]::Escape($name))`$" } | Select-Object -First 1
    if (-not $line) { Fail "SHA256SUMS has no entry for $name" }
    $want = ($line -split '\s+')[0].ToLower()
    $got = (Get-FileHash -Algorithm SHA256 (Join-Path $tmp $name)).Hash.ToLower()
    if ($want -ne $got) { Fail "checksum mismatch for $name (expected $want, got $got)" }

    Expand-Archive -Path (Join-Path $tmp $name) -DestinationPath $tmp -Force
    New-Item -ItemType Directory -Path $InstallDir -Force | Out-Null
    Copy-Item (Join-Path $tmp 'kaf.exe') $exe -Force
} finally {
    Remove-Item -Recurse -Force $tmp -ErrorAction SilentlyContinue
}

Update-UserPath
Write-Host "Installed $(& $exe --version) to $InstallDir"
Write-Host 'Next: kaf topics   (local broker on localhost:9092, no config needed)'
Write-Host 'Uninstall: run this script with -Uninstall'
