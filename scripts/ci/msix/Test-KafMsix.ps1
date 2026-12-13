#Requires -Version 7.3
[CmdletBinding()]
param(
    [Parameter(Mandatory)] [string] $RepoRoot,
    [Parameter(Mandatory)] [string] $OutputPath
)

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

function Assert-Equal($Actual, $Expected, [string] $Label) {
    if ($Actual -cne $Expected) { throw "${Label}: expected '$Expected', got '$Actual'." }
}

function Assert-Pe([string] $Path, [int] $Subsystem) {
    $reader = [IO.BinaryReader]::new([IO.File]::OpenRead($Path))
    try {
        $name = [IO.Path]::GetFileName($Path)
        Assert-Equal ($reader.ReadUInt16()) 0x5a4d "$name DOS signature"
        $reader.BaseStream.Position = 0x3c # e_lfanew: offset of the PE header
        $pe = $reader.ReadUInt32()
        $reader.BaseStream.Position = $pe
        Assert-Equal ($reader.ReadUInt32()) 0x4550 "$name PE signature"
        Assert-Equal ($reader.ReadUInt16()) 0x8664 "$name AMD64 machine"
        $reader.BaseStream.Position = $pe + 24 # signature and COFF header
        Assert-Equal ($reader.ReadUInt16()) 0x20b "$name PE32+ optional header"
        $reader.BaseStream.Position = $pe + 24 + 68 # optional-header Subsystem field
        Assert-Equal ($reader.ReadUInt16()) $Subsystem "$name subsystem"
    } finally { $reader.Dispose() }
}

function Assert-Manifest([string] $Path) {
    [xml] $xml = Get-Content -LiteralPath $Path -Raw
    $base = 'http://schemas.microsoft.com/appx/manifest/'
    $ns = [Xml.XmlNamespaceManager]::new($xml.NameTable)
    $ns.AddNamespace('f', $base + 'foundation/windows10')
    $ns.AddNamespace('uap', $base + 'uap/windows10')
    $ns.AddNamespace('uap5', $base + 'uap/windows10/5')
    $ns.AddNamespace('desktop4', $base + 'desktop/windows10/4')
    $ns.AddNamespace('rescap', $base + 'foundation/windows10/restrictedcapabilities')
    $nav = $xml.CreateNavigator()
    $pkg = '/f:Package'
    $app = "$pkg/f:Applications/f:Application"
    $extension = "$app/f:Extensions/uap5:Extension[@Category='windows.appExecutionAlias']"
    $alias = "$extension/uap5:AppExecutionAlias/uap5:ExecutionAlias"
    $expected = @{
        "$pkg/f:Identity/@Name" = 'Kaf.Pilot.Desktop'
        "$pkg/f:Identity/@Version" = '1.0.0.0'
        "$pkg/f:Identity/@Publisher" = 'CN=Kaf MSIX Pilot'
        "$pkg/f:Identity/@ProcessorArchitecture" = 'x64'
        "$pkg/f:Dependencies/f:TargetDeviceFamily/@Name" = 'Windows.Desktop'
        "$pkg/f:Dependencies/f:TargetDeviceFamily/@MinVersion" = '10.0.26100.0'
        "$pkg/f:Dependencies/f:TargetDeviceFamily/@MaxVersionTested" = '10.0.26100.0'
        "$pkg/f:Capabilities/rescap:Capability/@Name" = 'runFullTrust'
        "$pkg/f:Properties/f:Logo" = 'Assets\StoreLogo.png'
        "$app/@Id" = 'Kaf'
        "$app/@Executable" = 'kaf-desktop.exe'
        "$app/@EntryPoint" = 'Windows.FullTrustApplication'
        "$app/@desktop4:SupportsMultipleInstances" = 'true'
        "$app/uap:VisualElements/@Square44x44Logo" = 'Assets\Square44x44Logo.png'
        "$app/uap:VisualElements/@Square150x150Logo" = 'Assets\Square150x150Logo.png'
        "$extension/@Executable" = 'kaf.exe'
        "$extension/@EntryPoint" = 'Windows.FullTrustApplication'
        "$extension/uap5:AppExecutionAlias/@desktop4:Subsystem" = 'console'
        "$alias/@Alias" = 'kaf.exe'
    }
    foreach ($item in $expected.GetEnumerator()) {
        Assert-Equal ($nav.Evaluate("count($($item.Key))", $ns)) 1 $item.Key
        Assert-Equal ($nav.Evaluate("string($($item.Key))", $ns)) $item.Value $item.Key
    }
    Assert-Equal ($nav.Evaluate("count($app)", $ns)) 1 'Start application count'
    Assert-Equal ($nav.Evaluate("count($alias/@*)", $ns)) 1 'Alias attribute count'
}

if (-not $IsWindows) { throw 'Run this test on a Windows build runner with the Windows SDK.' }
$makeAppx = Get-Command makeappx.exe -CommandType Application -ErrorAction SilentlyContinue |
    Select-Object -First 1 -ExpandProperty Source
if (-not $makeAppx) {
    $sdk = Join-Path ${env:ProgramFiles(x86)} 'Windows Kits\10\bin'
    $makeAppx = Get-ChildItem -LiteralPath $sdk -Directory | Where-Object Name -Match '^\d+\.\d+\.\d+\.\d+$' |
        Sort-Object { [version] $_.Name } -Descending | ForEach-Object { Join-Path $_.FullName 'x64\makeappx.exe' } |
        Where-Object { Test-Path -LiteralPath $_ -PathType Leaf } | Select-Object -First 1
}
if (-not $makeAppx) { throw 'makeappx.exe was not found on PATH or in the installed Windows SDK.' }
$work = [IO.Directory]::CreateTempSubdirectory('kaf-msix-test-').FullName
try {
    $package = Join-Path $work 'kaf-desktop-x64.msix'
    & (Join-Path $PSScriptRoot 'Build-KafMsix.ps1') -RepoRoot $RepoRoot -OutputPath $package
    $zip = [IO.Compression.ZipFile]::OpenRead($package)
    try {
        if ($zip.GetEntry('AppxSignature.p7x')) { throw 'The pilot package must be unsigned.' }
    } finally { $zip.Dispose() }
    $unpacked = Join-Path $work 'unpacked'
    & $makeAppx unpack /no /p $package /d $unpacked
    if ($LASTEXITCODE -ne 0) { throw "MakeAppx unpack failed ($LASTEXITCODE)." }

    Assert-Manifest (Join-Path $unpacked 'AppxManifest.xml')
    if (-not (Test-Path -LiteralPath (Join-Path $unpacked 'LICENSE') -PathType Leaf)) { throw 'Missing LICENSE.' }
    Add-Type -AssemblyName System.Drawing.Common
    $logos = @{ StoreLogo = 50; Square44x44Logo = 44; Square150x150Logo = 150 }
    foreach ($logo in $logos.GetEnumerator()) {
        $image = [System.Drawing.Image]::FromFile((Join-Path $unpacked "Assets\$($logo.Key).png"))
        try {
            Assert-Equal $image.RawFormat.Guid ([System.Drawing.Imaging.ImageFormat]::Png.Guid) "$($logo.Key) format"
            Assert-Equal $image.Width $logo.Value "$($logo.Key) width"
            Assert-Equal $image.Height $logo.Value "$($logo.Key) height"
        } finally { $image.Dispose() }
    }
    $cli = Join-Path $unpacked 'kaf.exe'
    Assert-Pe $cli 3 # IMAGE_SUBSYSTEM_WINDOWS_CUI
    Assert-Pe (Join-Path $unpacked 'kaf-desktop.exe') 2 # IMAGE_SUBSYSTEM_WINDOWS_GUI
    $version = & $cli --version | Out-String
    if ($LASTEXITCODE -ne 0 -or $version.Trim() -notmatch '^kaf \d+\.\d+\.\d+\S*$') {
        throw "Unexpected kaf --version result ($LASTEXITCODE): $version"
    }
    $help = & $cli --help | Out-String
    if ($LASTEXITCODE -ne 0 -or $help -notmatch '(?m)^Usage: kaf\b' -or $help -notmatch '(?m)^\s+desktop\s') {
        throw "Unexpected kaf --help result ($LASTEXITCODE): $help"
    }
    [IO.File]::Copy($package, $OutputPath)
    Write-Output 'Unsigned MSIX, launch manifest, PNG dimensions, x64 PE subsystems and CLI smoke checks passed.'
} finally {
    Remove-Item -LiteralPath $work -Recurse -Force -ErrorAction Continue
}
