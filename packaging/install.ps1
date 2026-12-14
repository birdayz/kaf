<#
.SYNOPSIS
Installs kaf from a GitHub release (Windows x86_64).

.DESCRIPTION
  & { irm https://github.com/birdayz/kaf/releases/latest/download/kaf-installer.ps1 | iex }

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

# Registry names are case insensitive. PowerShell's -contains also ignores
# differences such as composed versus decomposed Unicode characters.
function Test-RegistryValue($key, [string]$name) {
    foreach ($valueName in $key.GetValueNames()) {
        if ([StringComparer]::OrdinalIgnoreCase.Equals($valueName, $name)) { return $true }
    }
    return $false
}

# Preserve both the raw separators and literal %VARIABLE% references. The
# Environment API expands REG_EXPAND_SZ when reading and writes REG_SZ.
function Read-UserPath($key) {
    if (-not (Test-RegistryValue $key 'Path')) { return [pscustomobject]@{ Value = $null; Kind = $null } }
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

function Test-PathSnapshot($key, $state) {
    $current = Read-UserPath $key
    return $current.Kind -eq $state.Kind -and [StringComparer]::Ordinal.Equals($current.Value, $state.Value)
}

function Update-UserPath($key, $owners, [switch]$Remove, $Transaction = @{ Committed = $false }) {
    $ownerKey = 'HKCU\Software\Kaf\Installer\Path'
    for ($attempt = 0; $attempt -lt 5; $attempt++) {
        $state = Read-UserPath $key
        $entries = @()
        if ($null -ne $state.Kind) { $entries = $state.Value -split ';' }
        $hasOwner = $owners -and (Test-RegistryValue $owners $InstallDir)
        $owned = $null
        if ($hasOwner -and $owners.GetValueKind($InstallDir) -eq 'String') {
            $value = $owners.GetValue($InstallDir, $null, 'DoNotExpandEnvironmentNames')
            if ($value -is [string] -and [StringComparer]::OrdinalIgnoreCase.Equals($value, $InstallDir)) { $owned = $value }
        }
        if ($Remove) {
            if ($null -eq $owned) {
                $Transaction.Committed = $true
                return $false
            }
            $indices = @(for ($i = 0; $i -lt $entries.Count; $i++) {
                if ([StringComparer]::Ordinal.Equals($entries[$i], $owned)) { $i }
            })
            if ($indices.Count -eq 1) {
                $remaining = @(for ($i = 0; $i -lt $entries.Count; $i++) {
                    if ($i -ne $indices[0]) { $entries[$i] }
                })
            }
        } else {
            foreach ($entry in $entries) {
                if ([StringComparer]::OrdinalIgnoreCase.Equals($entry, $InstallDir) -or
                    (Test-InstallPathEntry $entry $state.Kind)) {
                    $Transaction.Committed = $true
                    return $false
                }
            }
            if ($hasOwner -and $null -eq $owned) {
                Fail "unexpected kaf PATH ownership marker for $InstallDir; inspect the value in $ownerKey or choose another directory"
            }
        }

        # The mutex serializes kaf, not Registry Editor or other installers.
        # Recompute if an outside writer changed PATH during this calculation.
        if (-not (Test-PathSnapshot $key $state)) { continue }
        $hasMarker = Test-RegistryValue $owners ''
        $created = $hasMarker -and $owners.GetValueKind('') -eq 'String' -and
            [StringComparer]::Ordinal.Equals($owners.GetValue('', $null, 'DoNotExpandEnvironmentNames'), 'created')
        $create = -not $Remove -and $null -eq $state.Kind
        if ($create -and $hasMarker -and -not $created) {
            Fail "unexpected kaf PATH ownership marker; inspect the default value in $ownerKey before retrying"
        }
        $changedOwner = $changedMarker = $false
        $ownerUndoFailed = $markerUndoFailed = $false
        try {
            # Update ownership first. Even a missing or duplicated token must
            # relinquish its marker, without changing PATH in those cases.
            if ($Remove) {
                $owners.DeleteValue($InstallDir)
                $changedOwner = $true
                if ($created -and $owners.ValueCount -eq 1) {
                    $owners.DeleteValue('')
                    $changedMarker = $true
                }
                if ($indices.Count -ne 1) {
                    $Transaction.Committed = $true
                    if ($indices.Count -gt 1) { Write-Warning -WarningAction Continue 'Multiple identical user PATH entries; leaving them untouched.' }
                    return $false
                }
            } else {
                $owners.SetValue($InstallDir, $InstallDir, 'String')
                $changedOwner = $true
                if ($create -and -not $created) {
                    $owners.SetValue('', 'created', 'String')
                    $changedMarker = $true
                }
            }

            # Another writer can run during the ownership updates. Recheck
            # immediately before writing PATH; registry reads and writes are
            # separate calls, so the final read/write pair is not atomic.
            if (Test-PathSnapshot $key $state) {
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
                # Record the write before returning across a cancellable
                # PowerShell command boundary to the file transaction.
                $Transaction.PathChanged = $Transaction.Committed = $true
                return $true
            }
        } finally {
            # Cancellation bypasses catch. Undo each completed change even if
            # the other undo fails, without masking the original exception.
            if (-not $Transaction.Committed) {
                try {
                    if ($changedOwner) {
                        try {
                            if ($null -eq $owned) { $owners.DeleteValue($InstallDir, $false) }
                            else { $owners.SetValue($InstallDir, $owned, 'String') }
                        } catch { $ownerUndoFailed = $true }
                    }
                } finally {
                    if ($changedMarker) {
                        try {
                            if ($created) { $owners.SetValue('', 'created', 'String') }
                            else { $owners.DeleteValue('', $false) }
                        } catch { $markerUndoFailed = $true }
                    }
                }
                # Even a warning can be interrupted. Finish both undos first.
                if ($ownerUndoFailed) { Write-Warning -WarningAction Continue "Could not roll back the $InstallDir value in $ownerKey." }
                if ($markerUndoFailed) { Write-Warning -WarningAction Continue "Could not roll back the default value in $ownerKey." }
            }
        }
        if ($ownerUndoFailed -or $markerUndoFailed) { Fail "could not roll back kaf PATH ownership; inspect $ownerKey before retrying" }
    }
    Fail 'user PATH kept changing; retry the operation'
}

# No more path length than kaf.exe itself on Windows PowerShell 5.1.
function New-KafSibling {
    do { $path = Join-Path $InstallDir ([IO.Path]::GetRandomFileName().Substring(0, 7)) }
    while ([IO.File]::Exists($path) -or [IO.Directory]::Exists($path))
    return $path
}

function Set-KafExecutable($staged, $backup, $transaction) {
    if ($backup) { [IO.File]::Replace($staged, $exe, $backup) }
    else { [IO.File]::Move($staged, $exe) }
    $transaction.Swapped = $true
}

function Get-KafFingerprint([string]$path) {
    if ([Environment]::OSVersion.Platform -eq 'Win32NT') { return [Kaf.InstallerV1]::FileFingerprint($path) }
}

function Enter-KafGuard($path, $fingerprint, $transaction) {
    # Hold a read lock from before launch through PATH commit. A writer could
    # otherwise change the bytes in place without changing the NTFS file ID.
    $transaction.Guard = [IO.File]::OpenRead($path)
    if (-not [StringComparer]::Ordinal.Equals([Kaf.InstallerV1]::Fingerprint($transaction.Guard), $fingerprint)) {
        Fail 'installation changed before version check; retry in another directory'
    }
}

# Windows PowerShell can expand brackets in a command path as wildcards.
# Give Windows the literal filename, even if a sibling matches the pattern.
function Get-KafVersion {
    if ([Environment]::OSVersion.Platform -ne 'Win32NT') {
        $versionText = & $exe --version
        if ($LASTEXITCODE -ne 0) { Fail "version check failed for $exe" }
        return $versionText
    }
    $start = [Diagnostics.ProcessStartInfo]::new($exe, '--version')
    $start.UseShellExecute = $false
    $start.RedirectStandardOutput = $true
    $process = [Diagnostics.Process]::new()
    $process.StartInfo = $start
    return Wait-KafProbe $process ([Diagnostics.Stopwatch]::StartNew())
}

function Read-KafProbe($reader, $buffer) {
    return [Kaf.InstallerV1]::ReadAvailable($reader.BaseStream, $buffer)
}

function Wait-KafProbe($process, $clock) {
    $buffer = [byte[]]::new(8192)
    $output = [IO.MemoryStream]::new()
    $reader = $failure = $null
    $started = $false
    try {
        $started = $process.Start()
        $reader = $process.StandardOutput
        $exitTime = $null
        $eof = $false
        while ($true) {
            if ($null -eq $exitTime) {
                if ($process.HasExited) {
                    if ($process.ExitCode -ne 0) { Fail "version check failed for $exe" }
                    $exitTime = $clock.ElapsedMilliseconds
                } elseif ($clock.ElapsedMilliseconds -ge 10000) { Fail "version check timed out for $exe" }
            }
            if ($null -ne $exitTime) {
                if ($eof) { break }
                if ($clock.ElapsedMilliseconds - $exitTime -ge 2000) {
                    Fail "version check timed out reading output from $exe"
                }
            }
            # A descendant may keep stdout open after kaf exits. Never leave a
            # pending read in the caller's PowerShell session, even on failure.
            if (-not $eof) {
                $count = Read-KafProbe $reader $buffer
                if ($count -gt 0) {
                    if ($output.Length + $count -gt 1MB) { Fail "version output exceeds 1 MiB for $exe" }
                    $output.Write($buffer, 0, $count)
                    continue
                }
                $eof = $count -lt 0
            }
            [Threading.Thread]::Sleep(10)
        }
        return $reader.CurrentEncoding.GetString($output.ToArray()).Trim()
    } catch {
        $failure = $_
        throw
    } finally {
        # A first Ctrl+C can arrive inside finally. Use direct method calls:
        # a PowerShell command here could be stopped before it kills the child.
        try {
            if ($started -and -not $process.HasExited) {
                try { $process.Kill() } catch { if (-not $process.HasExited) { throw } }
                if (-not $process.WaitForExit(5000)) { Fail "version check timed out; close $exe and retry" }
            }
        } catch {
            $reason = if ($failure) { $failure.Exception.Message } else { 'version check interrupted' }
            Fail "$reason; could not stop $exe ($($_.Exception.Message))"
        } finally {
            if ($reader) { $reader.Dispose() }
            $process.Dispose()
            $output.Dispose()
        }
    }
}

# Keep the old binary until the new one runs and PATH and ownership are recorded.
function Invoke-KafTransaction($registry, [string]$Source, [switch]$Remove, $transaction = @{}) {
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
        $transaction.Swapped = $transaction.Committed = $transaction.PathChanged = $false
        $transaction.Guard = $fingerprint = $failure = $null
        try {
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
                    $fingerprint = Get-KafFingerprint $staged
                    if ([IO.File]::Exists($exe)) { $backup = New-KafSibling }
                    Set-KafExecutable $staged $backup $transaction
                } finally {
                    if (-not $transaction.Swapped) {
                        try { [IO.File]::Delete($staged) } catch {
                            Write-Warning -WarningAction Continue "Could not remove staged file $staged"
                        }
                    }
                }
            }
            if ($fingerprint) { Enter-KafGuard $exe $fingerprint $transaction }
            $versionText = if (-not $Remove) { Get-KafVersion }
            if ($registry) {
                $null = Update-UserPath $key $owners -Remove:$Remove -Transaction $transaction
            } else {
                $transaction.Committed = $true
            }
        } catch {
            $failure = $_
            throw
        } finally {
            # ReplaceFile can move the original before failing (Win32 1177).
            # Keep rollback free of PowerShell commands until both deletion
            # and restoration finish, even if Ctrl+C arrives during cleanup.
            if ($transaction.Guard) { $transaction.Guard.Dispose() }
            if ($transaction.Committed) {
                if ($backup) {
                    try { [IO.File]::Delete($backup) } catch { Write-Warning -WarningAction Continue "Could not remove backup $backup" }
                }
            } elseif ($transaction.Swapped -or ($backup -and [IO.File]::Exists($backup))) {
                $reason = 'installation interrupted'
                if ($failure) { $reason = $failure.Exception.Message }
                $occupied = $false
                try {
                    if ($transaction.Swapped -and $fingerprint) {
                        $file = [Kaf.InstallerV1]::OpenForRollback($exe)
                        if ($null -ne $file) {
                            try {
                                $occupied = -not [StringComparer]::Ordinal.Equals([Kaf.InstallerV1]::Fingerprint($file), $fingerprint)
                                if (-not $occupied) { [Kaf.InstallerV1]::MarkForDeletion($file.SafeFileHandle) }
                            } finally { $file.Dispose() }
                        }
                    } elseif ($transaction.Swapped) { [IO.File]::Delete($exe) }
                    if ($backup -and -not $occupied) { [IO.File]::Move($backup, $exe) }
                } catch {
                    $detail = $_.Exception.Message
                    if ($backup) {
                        Fail "$reason; could not restore $exe ($detail); recover the previous executable from $backup"
                    }
                    Fail "$reason; could not remove $exe ($detail); inspect the current executable before retrying"
                }
                if ($occupied) {
                    $message = "$reason; $exe changed; left it untouched"
                    if ($backup) { $message += "; recover the previous executable from $backup" }
                    Fail $message
                }
            }
        }
        if ($Remove -and $backup) { Write-Host "removed $exe" }
        return [pscustomobject]@{ PathChanged = $transaction.PathChanged; Version = $versionText }
    } finally {
        if ($owners) { $owners.Dispose() }
        if ($key) { $key.Dispose() }
    }
}

function Initialize-KafSetup {
    if (-not ('Kaf.InstallerV1' -as [type])) {
        Add-Type -Namespace Kaf -Name InstallerV1 -MemberDefinition @'
[System.Runtime.InteropServices.DllImport("user32.dll", CharSet = System.Runtime.InteropServices.CharSet.Unicode)]
private static extern System.IntPtr SendMessageTimeout(System.IntPtr window, uint message, System.IntPtr param,
    string setting, uint flags, uint timeout, out System.IntPtr result);
public static void NotifyEnvironment() {
    System.IntPtr result;
    SendMessageTimeout(new System.IntPtr(0xffff), 0x1a, System.IntPtr.Zero, "Environment", 2, 5000, out result);
}

[System.Runtime.InteropServices.DllImport("kernel32.dll", SetLastError = true)]
private static extern bool PeekNamedPipe(Microsoft.Win32.SafeHandles.SafeFileHandle pipe,
    System.IntPtr buffer, int size, System.IntPtr read, out int available, System.IntPtr left);

// Windows PowerShell and pwsh expose the redirected stdout pipe as a FileStream.
// This is its only reader. Read a full buffer only when the pipe contains data;
// a byte-mode pipe returns immediately with as many bytes as are available.
public static int ReadAvailable(System.IO.FileStream pipe, byte[] buffer) {
    int available;
    if (!PeekNamedPipe(pipe.SafeFileHandle, System.IntPtr.Zero, 0, System.IntPtr.Zero,
                       out available, System.IntPtr.Zero)) {
        int error = System.Runtime.InteropServices.Marshal.GetLastWin32Error();
        if (error == 109) return -1; // ERROR_BROKEN_PIPE: all writers closed.
        throw new System.ComponentModel.Win32Exception(error);
    }
    return available == 0 ? 0 : pipe.Read(buffer, 0, buffer.Length);
}
// ReplaceFile retains the replacement file's ID. Check both ID and bytes
// on the deletion handle: a writer could replace or rewrite kaf.exe after
// we release the read lock and before rollback opens the file.
[System.Runtime.InteropServices.StructLayout(System.Runtime.InteropServices.LayoutKind.Sequential)]
private struct FileId {
    public ulong Volume;
    public System.Guid Identifier;
}
[System.Runtime.InteropServices.DllImport("kernel32.dll", SetLastError = true)]
private static extern bool GetFileInformationByHandleEx(Microsoft.Win32.SafeHandles.SafeFileHandle file,
    int kind, out FileId id, int size);
[System.Runtime.InteropServices.DllImport("kernel32.dll", CharSet = System.Runtime.InteropServices.CharSet.Unicode, SetLastError = true)]
private static extern Microsoft.Win32.SafeHandles.SafeFileHandle CreateFile(string path, uint access,
    uint share, System.IntPtr security, uint mode, uint flags, System.IntPtr template);
[System.Runtime.InteropServices.DllImport("kernel32.dll", SetLastError = true)]
private static extern bool SetFileInformationByHandle(Microsoft.Win32.SafeHandles.SafeFileHandle file,
    int kind, ref byte delete, int size);

private static string Identity(Microsoft.Win32.SafeHandles.SafeFileHandle handle) {
    FileId id;
    if (!GetFileInformationByHandleEx(handle, 18 /* FileIdInfo */, out id, 24))
        throw new System.ComponentModel.Win32Exception(System.Runtime.InteropServices.Marshal.GetLastWin32Error());
    return id.Volume.ToString("X16") + id.Identifier.ToString("N");
}
public static string Fingerprint(System.IO.FileStream file) {
    using (var hash = System.Security.Cryptography.SHA256.Create())
        return Identity(file.SafeFileHandle) + System.Convert.ToBase64String(hash.ComputeHash(file));
}
public static string FileFingerprint(string path) {
    using (var file = System.IO.File.OpenRead(path)) return Fingerprint(file);
}
public static System.IO.FileStream OpenForRollback(string path) {
    // GENERIC_READ | DELETE, FILE_SHARE_READ, OPEN_EXISTING, OPEN_REPARSE_POINT.
    var file = CreateFile(path, 0x80010000, 1, System.IntPtr.Zero, 3, 0x00200000, System.IntPtr.Zero);
    try {
        if (file.IsInvalid) {
            int error = System.Runtime.InteropServices.Marshal.GetLastWin32Error();
            if (error == 2) { file.Dispose(); return null; } // Already gone.
            throw new System.ComponentModel.Win32Exception(error);
        }
        return new System.IO.FileStream(file, System.IO.FileAccess.Read);
    } catch { file.Dispose(); throw; }
}
public static void MarkForDeletion(Microsoft.Win32.SafeHandles.SafeFileHandle file) {
    byte remove = 1;
    if (!SetFileInformationByHandle(file, 4 /* FileDispositionInfo */, ref remove, 1))
        throw new System.ComponentModel.Win32Exception(System.Runtime.InteropServices.Marshal.GetLastWin32Error());
}
'@
    }
}

function Invoke-KafChange([string]$Source, [switch]$Remove) {
    if ([Environment]::OSVersion.Platform -ne 'Win32NT') {
        return (Invoke-KafTransaction $null $Source -Remove:$Remove).Version
    }

    Initialize-KafSetup
    $identity = [Security.Principal.WindowsIdentity]::GetCurrent()
    try { $sid = $identity.User.Value } finally { $identity.Dispose() }
    $mutex = [Threading.Mutex]::new($false, "Global\kaf-installer-path-$sid")
    return Invoke-KafWindowsChange ([Microsoft.Win32.Registry]::CurrentUser) $mutex $Source -Remove:$Remove
}

function Invoke-KafWindowsChange($registry, $mutex, [string]$Source, [switch]$Remove) {
    $transaction = @{ PathChanged = $false }
    $held = $false
    try {
        try { $held = $mutex.WaitOne(30000) } catch [Threading.AbandonedMutexException] { $held = $true }
        if (-not $held) { Fail 'another kaf installation is in progress; retry the operation' }
        $result = Invoke-KafTransaction $registry $Source -Remove:$Remove -Transaction $transaction
    } finally {
        try {
            if ($held) { $mutex.ReleaseMutex() }
            # Explorer needs the committed update even when the caller stopped
            # before Invoke-KafTransaction could return its result.
            if ($transaction.PathChanged) { [Kaf.InstallerV1]::NotifyEnvironment() }
        } finally { $mutex.Dispose() }
    }
    if ($transaction.PathChanged -and -not $Remove) {
        Write-Host "Added $InstallDir to your PATH; open a new terminal to use kaf."
    }
    return $result.Version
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
    $installedVersion = Invoke-KafChange -Source (Join-Path $tmp 'kaf.exe')
} finally {
    Remove-Item -Recurse -Force $tmp -ErrorAction SilentlyContinue
}

Write-Host "Installed $installedVersion to $InstallDir"
Write-Host 'Next: kaf topics   (local broker on localhost:9092, no config needed)'
Write-Host 'Uninstall: run this script with -Uninstall'
