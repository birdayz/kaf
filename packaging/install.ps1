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
Remove kaf.exe and the PATH entry added by this installer. Your clusters in %USERPROFILE%\.kaf\config are kept.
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
$provider = $drive = $null
$InstallDir = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($InstallDir, [ref]$provider, [ref]$drive)
if ($provider.Name -ne 'FileSystem') { Fail 'choose a filesystem install directory' }
$InstallDir = [IO.Path]::GetFullPath($InstallDir)
if ($InstallDir -ne [IO.Path]::GetPathRoot($InstallDir)) { $InstallDir = $InstallDir.TrimEnd([char[]]'\/') }
if ($InstallDir.Contains(';')) { Fail 'choose an install directory without semicolons for PATH' }
if (-not $Uninstall -and [Environment]::OSVersion.Platform -eq 'Win32NT' -and $InstallDir -match '%[^%]+%') {
    Fail 'choose an install directory without %VARIABLE% references; Windows can expand them in PATH'
}
$exe = Join-Path $InstallDir 'kaf.exe'

# Preserve both the raw separators and literal %VARIABLE% references. The
# Environment API expands REG_EXPAND_SZ when reading and writes REG_SZ.
function Read-UserPath($key) {
    if ($key.GetValueNames() -notcontains 'Path') { return [pscustomobject]@{ Value = $null; Kind = $null } }
    $kind = $key.GetValueKind('Path')
    if ($kind -notin 'String', 'ExpandString') { Fail 'unexpected user PATH registry type' }
    [pscustomobject]@{ Value = $key.GetValue('Path', $null, 'DoNotExpandEnvironmentNames'); Kind = $kind }
}

function Test-InstallPathEntry([string]$entry, $kind) {
    if ($kind -eq 'ExpandString') { $entry = [Environment]::ExpandEnvironmentVariables($entry) }
    # Compare equivalent absolute entries, but never reinterpret relative PATH entries
    # against the installer's current directory.
    $entry = $entry.Trim('"')
    if ($entry -notmatch '^(?:[A-Za-z]:[\\/]|[\\/]{2})') { return $false }
    try {
        [StringComparer]::OrdinalIgnoreCase.Equals([IO.Path]::GetFullPath($entry).TrimEnd([char[]]'\/'), $InstallDir.TrimEnd([char[]]'\/'))
    } catch [ArgumentException], [NotSupportedException], [IO.PathTooLongException] { $false }
}

function Update-UserPath($key, $owners, [switch]$Remove) {
    for ($attempt = 0; $attempt -lt 5; $attempt++) {
        $state = Read-UserPath $key
        $entries = @()
        if ($null -ne $state.Kind) { $entries = $state.Value -split ';' }
        $owned = if ($owners) { $owners.GetValue($InstallDir, $null, 'DoNotExpandEnvironmentNames') }
        if ($Remove) {
            if ($owned -isnot [string] -or -not [StringComparer]::OrdinalIgnoreCase.Equals($owned, $InstallDir)) { return $false }
            $indices = @(for ($i = 0; $i -lt $entries.Count; $i++) {
                if ([string]::Equals($entries[$i], $owned, [StringComparison]::Ordinal)) { $i }
            })
            if ($indices.Count -eq 1) {
                $remaining = @(for ($i = 0; $i -lt $entries.Count; $i++) {
                    if ($i -ne $indices[0]) { $entries[$i] }
                })
            }
        } else {
            foreach ($entry in $entries) {
                if ([StringComparer]::OrdinalIgnoreCase.Equals($entry, $InstallDir) -or
                    (Test-InstallPathEntry $entry $state.Kind)) { return $false }
            }
        }

        # The mutex serializes kaf, not Registry Editor or other installers.
        # Recompute if an outside writer changed PATH during this calculation.
        $current = Read-UserPath $key
        if ($current.Kind -ne $state.Kind -or $current.Value -cne $state.Value) { continue }
        $marker = $owners.GetValue('', $null, 'DoNotExpandEnvironmentNames')
        $created = $marker -is [string] -and $marker -ceq 'created' -and $owners.GetValueKind('') -eq 'String'
        $create = -not $Remove -and $null -eq $state.Kind
        if ($create -and $null -ne $marker -and -not $created) { Fail 'unexpected kaf PATH ownership marker' }
        $committed = $false
        try {
            # Update ownership first. Even a missing or duplicated token must
            # relinquish its marker, without changing PATH in those cases.
            if ($Remove) {
                $owners.DeleteValue($InstallDir)
                if ($created -and $owners.ValueCount -eq 1) { $owners.DeleteValue('') }
                if ($indices.Count -ne 1) {
                    if ($indices.Count -gt 1) { Write-Warning 'Multiple identical user PATH entries; leaving them untouched.' }
                    $committed = $true
                    return $false
                }
            } else {
                $owners.SetValue($InstallDir, $InstallDir, 'String')
                if ($create) { $owners.SetValue('', 'created', 'String') }
            }

            # Another writer can run during the ownership updates. Recheck
            # immediately before writing PATH; registry reads and writes are
            # separate calls, so the final read/write pair is not atomic.
            $current = Read-UserPath $key
            if ($current.Kind -ne $state.Kind -or $current.Value -cne $state.Value) { continue }
            if ($Remove) {
                if ($remaining.Count -eq 0 -and $state.Kind -eq 'ExpandString' -and $created) {
                    $key.DeleteValue('Path')
                } else {
                    $key.SetValue('Path', ($remaining -join ';'), $state.Kind)
                }
            } elseif ($create) {
                $key.SetValue('Path', $InstallDir, 'ExpandString')
            } else {
                $key.SetValue('Path', "$($state.Value);$InstallDir", $state.Kind)
            }
            $committed = $true
            return $true
        } finally {
            if (-not $committed) {
                if ($null -eq $owned) { $owners.DeleteValue($InstallDir, $false) }
                else { $owners.SetValue($InstallDir, $owned, 'String') }
                if ($created) { $owners.SetValue('', 'created', 'String') }
                elseif ($create) { $owners.DeleteValue('', $false) }
            }
        }
    }
    Fail 'user PATH kept changing; retry the operation'
}

# No more path length than kaf.exe itself on Windows PowerShell 5.1.
function New-KafSibling {
    do { $path = Join-Path $InstallDir ([IO.Path]::GetRandomFileName().Substring(0, 7)) }
    while ([IO.File]::Exists($path) -or [IO.Directory]::Exists($path))
    return $path
}

function Set-KafExecutable($staged, $backup) {
    if ($backup) { [IO.File]::Replace($staged, $exe, $backup) }
    else { [IO.File]::Move($staged, $exe) }
}

function Restore-KafExecutable($backup) {
    try {
        [IO.File]::Move($backup, $exe)
    } catch { Fail "could not restore $exe; recover the previous executable from $backup" }
}

# Keep the old binary on the same volume until PATH and its ownership are recorded.
function Invoke-KafTransaction($registry, [string]$Source, [switch]$Remove) {
    $key = $owners = $null
    $backup = $null
    try {
        if ($registry) {
            $key = $registry.CreateSubKey('Environment')
            $null = Read-UserPath $key
            # Open both keys for writing before touching kaf.exe. Ownership lives
            # outside the install directory, which may contain unrelated files.
            $ownerKey = 'Software\Kaf\Installer\Path'
            $owners = if ($Remove) { $registry.OpenSubKey($ownerKey, $true) } else { $registry.CreateSubKey($ownerKey) }
        }
        if ($Remove) {
            if ([IO.File]::Exists($exe)) {
                $backup = New-KafSibling
                [IO.File]::Move($exe, $backup)
            }
        } else {
            [void][IO.Directory]::CreateDirectory($InstallDir)
            $staged = New-KafSibling
            try {
                [IO.File]::Copy($Source, $staged)
                if ([IO.File]::Exists($exe)) { $backup = New-KafSibling }
                Set-KafExecutable $staged $backup
            } catch {
                # ReplaceFile can move the original before failing (Win32 1177).
                if ($backup -and [IO.File]::Exists($backup) -and -not [IO.File]::Exists($exe)) {
                    Restore-KafExecutable $backup
                }
                throw
            } finally { [IO.File]::Delete($staged) }
        }
        try {
            if ($registry) { Update-UserPath $key $owners -Remove:$Remove }
        } catch {
            if (-not $Remove) { [IO.File]::Delete($exe) }
            if ($backup) { Restore-KafExecutable $backup }
            throw
        }
        if ($backup) {
            try { [IO.File]::Delete($backup) } catch { Write-Warning "Could not remove backup $backup" }
            if ($Remove) { Write-Host "removed $exe" }
        }
    } finally {
        if ($owners) { $owners.Dispose() }
        if ($key) { $key.Dispose() }
    }
}

function Invoke-KafChange([string]$Source, [switch]$Remove) {
    if ([Environment]::OSVersion.Platform -ne 'Win32NT') {
        Invoke-KafTransaction $null $Source -Remove:$Remove
        return
    }

    # Initialize the notifier before reading PATH, then notify Explorer after releasing the lock.
    if (-not ('Kaf.Setup' -as [type])) {
        Add-Type -Namespace Kaf -Name Setup -MemberDefinition @'
[System.Runtime.InteropServices.DllImport("user32.dll", CharSet = System.Runtime.InteropServices.CharSet.Unicode)]
public static extern System.IntPtr SendMessageTimeout(System.IntPtr window, uint message, System.IntPtr param,
    string setting, uint flags, uint timeout, out System.IntPtr result);
'@
    }
    $identity = [Security.Principal.WindowsIdentity]::GetCurrent()
    try { $sid = $identity.User.Value } finally { $identity.Dispose() }
    $mutex = [Threading.Mutex]::new($false, "Global\kaf-installer-path-$sid")
    $held = $false
    try {
        try { $held = $mutex.WaitOne(30000) } catch [Threading.AbandonedMutexException] { $held = $true }
        if (-not $held) { Fail 'another kaf installation is in progress; retry the operation' }
        $changed = Invoke-KafTransaction ([Microsoft.Win32.Registry]::CurrentUser) $Source -Remove:$Remove
    } finally {
        if ($held) { $mutex.ReleaseMutex() }
        $mutex.Dispose()
    }
    if ($changed) {
        $result = [IntPtr]::Zero
        [void][Kaf.Setup]::SendMessageTimeout([IntPtr]0xffff, 0x1a, [IntPtr]::Zero, 'Environment', 2, 5000, [ref]$result)
        if (-not $Remove) { Write-Host "Added $InstallDir to your PATH; open a new terminal to use kaf." }
    }
}

if ($Uninstall) {
    Invoke-KafChange -Remove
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
    Invoke-KafChange -Source (Join-Path $tmp 'kaf.exe')
} finally {
    Remove-Item -Recurse -Force $tmp -ErrorAction SilentlyContinue
}

# Windows PowerShell can expand brackets in a command path as wildcards.
# Give Windows the literal filename, even if a sibling matches the pattern.
if ([Environment]::OSVersion.Platform -eq 'Win32NT') {
    $start = [Diagnostics.ProcessStartInfo]::new($exe, '--version')
    $start.UseShellExecute = $false
    $start.RedirectStandardOutput = $true
    $process = [Diagnostics.Process]::Start($start)
    try {
        $installedVersion = $process.StandardOutput.ReadToEnd().Trim()
        $process.WaitForExit()
        if ($process.ExitCode -ne 0) { Fail "version check failed for $exe" }
    } finally { $process.Dispose() }
} else {
    $installedVersion = & $exe --version
}
Write-Host "Installed $installedVersion to $InstallDir"
Write-Host 'Next: kaf topics   (local broker on localhost:9092, no config needed)'
Write-Host 'Uninstall: run this script with -Uninstall'
