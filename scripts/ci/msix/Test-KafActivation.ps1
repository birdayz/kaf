# Run with Windows PowerShell 5.1 on a disposable windows-2025 hosted runner only.
#Requires -Version 5.1
[CmdletBinding()]
param([Parameter(Mandatory)] [string] $PackagePath)

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

if ($env:GITHUB_ACTIONS -cne 'true' -or $env:RUNNER_ENVIRONMENT -cne 'github-hosted' -or
    $env:RUNNER_OS -cne 'Windows' -or $PSVersionTable.PSEdition -ne 'Desktop') {
    throw 'Requires Windows PowerShell 5.1 on a disposable GitHub-hosted Windows runner.'
}
$os = Get-CimInstance -ClassName Win32_OperatingSystem -Property BuildNumber, ProductType
if ($os.BuildNumber -ne '26100' -or $os.ProductType -ne 3) { throw 'Requires the Windows Server 2025 runner image.' }
$session = (Get-Process -Id $PID).SessionId
if (-not [Environment]::UserInteractive -or $session -eq 0 -or
    -not (Get-Process -Name explorer -ErrorAction SilentlyContinue | Where-Object SessionId -eq $session)) {
    throw 'No interactive Explorer session; Start activation cannot be tested on this runner.'
}
$principal = [Security.Principal.WindowsPrincipal]::new([Security.Principal.WindowsIdentity]::GetCurrent())
if (-not $principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) {
    throw 'The runner token must already be elevated to manage LocalMachine\TrustedPeople. No elevation was attempted.'
}
$name = 'Kaf.Pilot.Desktop'
$publisher = 'CN=Kaf MSIX Pilot'
$aliasDir = Join-Path ([Environment]::GetFolderPath('LocalApplicationData')) 'Microsoft\WindowsApps'
$aliasPath = Join-Path $aliasDir 'kaf.exe'
function Test-KafAlias {
    (Test-Path -LiteralPath $aliasDir) -and
        [bool](Get-ChildItem -LiteralPath $aliasDir -Filter 'kaf.exe' -Force | Select-Object -First 1)
}
if ((Get-AppxPackage -AllUsers -Name $name) -or (Get-Command -Name kaf,kaf.exe -ErrorAction SilentlyContinue) -or (Test-KafAlias)) {
    throw 'The pilot package or kaf.exe already exists; refusing to run.'
}
$null = Get-Command Get-StartApps, New-SelfSignedCertificate, Add-AppxPackage, Remove-AppxPackage
$signTool = Get-Command signtool.exe -CommandType Application -ErrorAction SilentlyContinue |
    Select-Object -First 1 -ExpandProperty Source
if (-not $signTool) {
    $sdk = Join-Path ${env:ProgramFiles(x86)} 'Windows Kits\10\bin'
    $signTool = Get-ChildItem -LiteralPath $sdk -Directory | Where-Object Name -Match '^\d+\.\d+\.\d+\.\d+$' |
        Sort-Object { [version] $_.Name } -Descending | ForEach-Object { Join-Path $_.FullName 'x64\signtool.exe' } |
        Where-Object { Test-Path -LiteralPath $_ -PathType Leaf } | Select-Object -First 1
}
if (-not $signTool) { throw 'Windows SDK SignTool was not found.' }

Add-Type -AssemblyName System.IO.Compression.FileSystem
$source = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($PackagePath)
if ([IO.Path]::GetExtension($source) -ne '.msix' -or $source -notmatch '^[A-Za-z]:\\' -or
    [IO.DriveInfo]::new([IO.Path]::GetPathRoot($source)).DriveType -ne [IO.DriveType]::Fixed) {
    throw 'PackagePath must identify a local MSIX.'
}
$archive = [IO.Compression.ZipFile]::OpenRead($source)
try {
    $entry = $archive.GetEntry('AppxManifest.xml')
    if (-not $entry -or $archive.GetEntry('AppxSignature.p7x')) { throw 'Expected an unsigned MSIX pilot.' }
    $stream = $entry.Open()
    try {
        $reader = [Xml.XmlReader]::Create($stream) # default settings prohibit DTDs
        try {
            $manifest = [Xml.XmlDocument]::new()
            $manifest.Load($reader)
        } finally { $reader.Dispose() }
    } finally { $stream.Dispose() }
    $identity = $manifest.DocumentElement.GetElementsByTagName('Identity', 'http://schemas.microsoft.com/appx/manifest/foundation/windows10').Item(0)
    if (-not $identity -or $identity.GetAttribute('Name') -cne $name -or
        $identity.GetAttribute('Publisher') -cne $publisher -or $identity.GetAttribute('Version') -cne '1.0.0.0' -or
        $identity.GetAttribute('ProcessorArchitecture') -cne 'x64') { throw 'Unexpected pilot package identity.' }
} finally { $archive.Dispose() }

# Require the active desktop, then activate the same AUMID that the Start entry uses.
Add-Type -TypeDefinition @'
using System;
using System.Runtime.InteropServices;
using System.Text;
[ComImport, Guid("2E941141-7F97-4756-BA1D-9DECDE894A3D"), InterfaceType(ComInterfaceType.InterfaceIsIUnknown)]
interface IKafActivation {
    [PreserveSig] int ActivateApplication([MarshalAs(UnmanagedType.LPWStr)] string app,
        [MarshalAs(UnmanagedType.LPWStr)] string args, uint options, out uint pid);
}
[ComImport, Guid("45BA127D-10A8-46EA-8AB7-56EA9078943C")]
class KafActivationManager { }
public static class KafActivation {
    [DllImport("wtsapi32.dll", EntryPoint = "WTSQuerySessionInformationW")]
    static extern bool QuerySession(IntPtr server, int session, int kind, out IntPtr value, out int size);
    [DllImport("wtsapi32.dll")] static extern void WTSFreeMemory(IntPtr value);
    [DllImport("user32.dll")] static extern IntPtr OpenInputDesktop(uint flags, bool inherit, uint access);
    [DllImport("user32.dll", CharSet = CharSet.Unicode)]
    static extern bool GetUserObjectInformation(IntPtr desktop, int index, StringBuilder value, int size, out int needed);
    [DllImport("user32.dll")] static extern bool CloseDesktop(IntPtr desktop);
    public static bool HasActiveDesktop(int session) {
        IntPtr value;
        int size;
        if (!QuerySession(IntPtr.Zero, session, 8, out value, out size)) return false; // WTSConnectState
        try { if (size < 4 || Marshal.ReadInt32(value) != 0) return false; } // WTSActive
        finally { WTSFreeMemory(value); }
        IntPtr desktop = OpenInputDesktop(0, false, 1); // DESKTOP_READOBJECTS
        if (desktop == IntPtr.Zero) return false;
        try {
            var name = new StringBuilder(128);
            return GetUserObjectInformation(desktop, 2, name, name.Capacity * 2, out size) &&
                name.ToString() == "Default"; // UOI_NAME; reject the locked/secure desktop
        } finally { CloseDesktop(desktop); }
    }
    public static uint Start(string app) {
        var manager = (IKafActivation)new KafActivationManager();
        try {
            uint pid;
            Marshal.ThrowExceptionForHR(manager.ActivateApplication(app, null, 2, out pid)); // AO_NOERRORUI
            return pid;
        } finally { Marshal.ReleaseComObject(manager); }
    }
}
'@
if (-not [KafActivation]::HasActiveDesktop($session)) { throw 'No active, unlocked desktop; no package or trust state changed.' }

function Wait-For([string] $What, [scriptblock] $Check) {
    $clock = [Diagnostics.Stopwatch]::StartNew()
    do {
        if (& $Check) { return }
        Start-Sleep -Milliseconds 250
    } while ($clock.Elapsed.TotalSeconds -lt 30)
    throw "Timed out waiting for $What."
}

$work = Join-Path ([IO.Path]::GetTempPath()) ('kaf-activation-' + [guid]::NewGuid().ToString('N'))
$cert = $desktopPath = $aumid = $null
$installAttempted = $false
$cleanupErrors = [Collections.Generic.List[string]]::new()
function Cleanup([string] $What, [scriptblock] $Action) {
    try { & $Action } catch { $cleanupErrors.Add($What) }
}
try {
    $null = [IO.Directory]::CreateDirectory($work)
    $copy = Join-Path $work 'kaf-pilot-test.msix'
    $probe = Join-Path $work 'console-probe.exe'
    [IO.File]::Copy($source, $copy)
    # Probe in a child, not this shell. ERROR_INVALID_HANDLE means the target has no console.
    Add-Type -OutputType ConsoleApplication -OutputAssembly $probe -TypeDefinition @'
using System;
using System.Runtime.InteropServices;
public static class KafConsoleProbe {
    [DllImport("kernel32.dll", SetLastError = true)] static extern bool FreeConsole();
    [DllImport("kernel32.dll", SetLastError = true)] static extern bool AttachConsole(uint pid);
    public static int Main(string[] args) {
        uint pid = UInt32.Parse(args[0]);
        if (!FreeConsole()) return 3;
        if (!AttachConsole(pid)) return Marshal.GetLastWin32Error() == 6 ? 0 : 3;
        FreeConsole();
        return 2;
    }
}
'@
    $certOptions = @{
        Type = 'CodeSigningCert'; Subject = $publisher; CertStoreLocation = 'Cert:\CurrentUser\My'
        KeyAlgorithm = 'RSA'; KeyLength = 2048; HashAlgorithm = 'SHA256'
        KeyExportPolicy = 'NonExportable'; NotAfter = (Get-Date).AddHours(2)
    }
    $cert = New-SelfSignedCertificate @certOptions
    & $signTool sign /q /fd SHA256 /s My /sha1 $cert.Thumbprint $copy
    if ($LASTEXITCODE -ne 0) { throw "Test signing failed ($LASTEXITCODE)." }
    $public = [Security.Cryptography.X509Certificates.X509Certificate2]::new($cert.RawData)
    $trust = [Security.Cryptography.X509Certificates.X509Store]::new('TrustedPeople', 'LocalMachine')
    try {
        $trust.Open([Security.Cryptography.X509Certificates.OpenFlags]'ReadWrite, OpenExistingOnly')
        $trust.Add($public)
    } finally { $trust.Close(); $public.Dispose() }

    $installAttempted = $true
    Add-AppxPackage -Path $copy
    $installed = Get-AppxPackage -Name $name
    if (-not $installed -or $installed.Publisher -cne $publisher) { throw 'Pilot package registration not found.' }
    $desktopPath = Join-Path $installed.InstallLocation 'kaf-desktop.exe'
    $aumid = $installed.PackageFamilyName + '!Kaf'
    Wait-For 'the Kaf Start registration' { Get-StartApps -Name Kaf | Where-Object AppID -eq $aumid }
    $activatedPid = [KafActivation]::Start($aumid)
    $app = Get-Process -Id $activatedPid
    if ($app.SessionId -ne $session -or $app.Path -ne $desktopPath) { throw 'Start activated an unexpected process.' }
    Wait-For 'the GPUI window' {
        $app.Refresh()
        if ($app.HasExited) { throw 'The activated GPUI process exited before opening a window.' }
        $app.MainWindowHandle -ne [IntPtr]::Zero
    }
    & $probe $activatedPid
    if ($LASTEXITCODE -ne 0) { throw "Console probe failed ($LASTEXITCODE; 2 means a console was attached)." }

    Wait-For 'the native kaf execution alias on PATH' {
        $command = Get-Command kaf -ErrorAction SilentlyContinue
        $command -and $command.CommandType -eq 'Application' -and $command.Source -eq $aliasPath
    }
    $version = & kaf --version | Out-String
    if ($LASTEXITCODE -ne 0 -or $version.Trim() -notmatch '^kaf \d+\.\d+\.\d+\S*$') { throw 'Alias version pipe failed.' }
    $help = & kaf --help | Out-String
    if ($LASTEXITCODE -ne 0 -or $help -notmatch '(?m)^Usage: kaf(?:\.exe)? ') { throw 'Alias help pipe failed.' }

    # The runner pipes are not a TTY. Check the TUI entry point without injecting desktop input.
    $uiHelp = & kaf ui --help | Out-String
    # clap uses argv[0], including the .exe suffix even when invoked as bare kaf.
    if ($LASTEXITCODE -ne 0 -or $uiHelp -notmatch '(?m)^Usage: kaf(?:\.exe)? ui \[OPTIONS\]\r?$') {
        throw "Alias TUI help pipe failed ($LASTEXITCODE): $uiHelp"
    }
    foreach ($option in @('--demo', '--theme', '--icons')) {
        if ($uiHelp -notmatch ('(?m)^[ \t]+' + [regex]::Escape($option) + '\b')) {
            throw "Alias TUI help is missing $option."
        }
    }
} finally {
    Cleanup 'desktop process' {
        if ($desktopPath) {
            Get-Process -Name 'kaf-desktop' -ErrorAction SilentlyContinue |
                Where-Object { $_.SessionId -eq $session -and $_.Path -eq $desktopPath } |
                ForEach-Object { $_.Kill(); if (-not $_.WaitForExit(5000)) { throw 'App did not exit.' } }
        }
    }
    Cleanup 'AppX uninstall, Start registration or alias' {
        if ($installAttempted) {
            Get-AppxPackage -Name $name | Where-Object Publisher -CEQ $publisher | ForEach-Object {
                Remove-AppxPackage -Package $_.PackageFullName
            }
            Wait-For 'pilot registration and alias removal' {
                -not ((Get-AppxPackage -AllUsers -Name $name) -or (Test-KafAlias) -or
                    (Get-Command -Name kaf,kaf.exe -ErrorAction SilentlyContinue) -or
                    ($aumid -and (Get-StartApps -Name Kaf | Where-Object AppID -eq $aumid)))
            }
        }
    }
    if ($cert) {
        Cleanup 'TrustedPeople certificate' {
            $path = 'Cert:\LocalMachine\TrustedPeople\' + $cert.Thumbprint
            if (Test-Path -LiteralPath $path) { Remove-Item -LiteralPath $path }
            if (Test-Path -LiteralPath $path) { throw 'Trust entry remains.' }
        }
        Cleanup 'test certificate and private key' {
            $path = 'Cert:\CurrentUser\My\' + $cert.Thumbprint
            Remove-Item -LiteralPath $path -DeleteKey
            if (Test-Path -LiteralPath $path) { throw 'Test certificate remains.' }
        }
        $cert.Dispose()
    }
    Cleanup 'temporary test files' {
        if (Test-Path -LiteralPath $work) { Remove-Item -LiteralPath $work -Recurse -Force }
    }
    if ($cleanupErrors.Count) { throw ('Activation cleanup incomplete: ' + ($cleanupErrors -join ', ')) }
}
Write-Output 'Pilot registration, Start activation without a console, bare kaf alias with CLI and TUI help, and uninstall verified.'
