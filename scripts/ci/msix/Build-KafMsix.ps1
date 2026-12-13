#Requires -Version 7.3
[CmdletBinding()]
param(
    [Parameter(Mandatory)] [string] $RepoRoot,
    [string] $OutputPath = 'kaf-desktop-x64.msix',
    [ValidatePattern('\A[A-Za-z0-9.-]{3,50}\z')] [string] $IdentityName = 'Kaf.Pilot.Desktop',
    [ValidatePattern('\A[1-9][0-9]{0,4}\.[0-9]{1,5}\.[0-9]{1,5}\.0\z')] [string] $Version = '1.0.0.0',
    [ValidateLength(1, 8192)] [string] $Publisher = 'CN=Kaf MSIX Pilot',
    [ValidateLength(1, 256)] [string] $PublisherDisplayName = 'Kaf MSIX Pilot',
    [ValidateLength(1, 256)] [string] $DisplayName = 'Kaf'
)

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

function Find-MakeAppx {
    $tool = Get-Command makeappx.exe -CommandType Application -ErrorAction SilentlyContinue | Select-Object -First 1
    if ($tool) { return $tool.Source }
    $sdk = Join-Path ${env:ProgramFiles(x86)} 'Windows Kits\10\bin'
    if (Test-Path -LiteralPath $sdk) {
        $tool = Get-ChildItem -LiteralPath $sdk -Directory |
            Where-Object Name -Match '^\d+\.\d+\.\d+\.\d+$' |
            Sort-Object { [version] $_.Name } -Descending |
            ForEach-Object { Join-Path $_.FullName 'x64\makeappx.exe' } |
            Where-Object { Test-Path -LiteralPath $_ -PathType Leaf } |
            Select-Object -First 1
        if ($tool) { return $tool }
    }
    throw 'makeappx.exe was not found on PATH or in the installed Windows SDK.'
}

function New-KafManifest([string] $Template) {
    [xml] $manifest = Get-Content -LiteralPath $Template -Raw
    $manifest.Package.Identity.SetAttribute('Name', $IdentityName)
    $manifest.Package.Identity.SetAttribute('Version', $Version)
    $manifest.Package.Identity.SetAttribute('Publisher', $Publisher)
    $manifest.Package.Properties.DisplayName = $DisplayName
    $manifest.Package.Properties.PublisherDisplayName = $PublisherDisplayName
    $manifest.Package.Applications.Application.VisualElements.SetAttribute('DisplayName', $DisplayName)
    return $manifest
}

function Write-KafLogos([string] $Source, [string] $Destination) {
    Add-Type -AssemblyName System.Drawing.Common
    $image = [System.Drawing.Image]::FromFile($Source)
    try {
        $logos = @{ StoreLogo = 50; Square44x44Logo = 44; Square150x150Logo = 150 }
        foreach ($logo in $logos.GetEnumerator()) {
            $size = $logo.Value
            $bitmap = [System.Drawing.Bitmap]::new($size, $size)
            try {
                $graphics = [System.Drawing.Graphics]::FromImage($bitmap)
                try {
                    $graphics.CompositingMode = [System.Drawing.Drawing2D.CompositingMode]::SourceCopy
                    $graphics.InterpolationMode = [System.Drawing.Drawing2D.InterpolationMode]::HighQualityBicubic
                    $graphics.DrawImage($image, 0, 0, $size, $size)
                } finally { $graphics.Dispose() }
                $bitmap.Save((Join-Path $Destination ($logo.Key + '.png')), [System.Drawing.Imaging.ImageFormat]::Png)
            } finally { $bitmap.Dispose() }
        }
    } finally { $image.Dispose() }
}

if (-not $IsWindows -or [System.Runtime.InteropServices.RuntimeInformation]::OSArchitecture -ne 'X64') {
    throw 'Run this pilot on x64 Windows.'
}
if (($Version.Split('.') | Where-Object { [int] $_ -gt 65535 })) {
    throw 'Each package version component must be at most 65535.'
}
$repo = (Resolve-Path -LiteralPath $RepoRoot).ProviderPath
$output = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($OutputPath)
if ([IO.Path]::GetExtension($output) -ne '.msix' -or (Test-Path -LiteralPath $output)) {
    throw 'OutputPath must be a new .msix file.'
}
$cargo = (Get-Command cargo.exe -CommandType Application | Select-Object -First 1).Source
$makeAppx = Find-MakeAppx
$manifest = New-KafManifest (Join-Path $PSScriptRoot 'AppxManifest.xml')
$target = 'x86_64-pc-windows-msvc'
$work = Join-Path ([IO.Path]::GetTempPath()) ('kaf-msix-' + [guid]::NewGuid().ToString('N'))
$stage = Join-Path $work 'stage'
$assets = Join-Path $stage 'Assets'
$targetDir = Join-Path $work 'target'
try {
    $null = [IO.Directory]::CreateDirectory($assets)
    $manifest.Save((Join-Path $stage 'AppxManifest.xml'))
    [IO.File]::Copy((Join-Path $repo 'LICENSE'), (Join-Path $stage 'LICENSE'))
    $notices = [IO.Directory]::CreateDirectory((Join-Path $stage 'Licenses')).FullName
    $gpuiAssets = Join-Path $repo 'crates\kaf-app-gpui\assets'
    foreach ($font in 'Inter-OFL.txt', 'JetBrainsMono-OFL.txt') {
        [IO.File]::Copy((Join-Path $gpuiAssets "fonts\$font"), (Join-Path $notices $font))
    }
    [IO.File]::Copy((Join-Path $gpuiAssets 'icons\LICENSE'), (Join-Path $notices 'Icons-LICENSE.txt'))
    Write-KafLogos (Join-Path $repo 'assets\brand\icon-512.png') $assets

    # Keep compiler flags local to these Cargo invocations. Static CRT matches the Windows CLI release.
    $options = @('--locked', '--release', '--target', $target, '--target-dir', $targetDir,
        '--config', 'target.x86_64-pc-windows-msvc.rustflags=["-C", "target-feature=+crt-static"]')
    Push-Location -LiteralPath $repo
    try {
        & $cargo build @options -p kaf --bin kaf
        if ($LASTEXITCODE -ne 0) { throw "Cargo CLI build failed ($LASTEXITCODE)." }
        # Only the GPUI exe gets the Windows subsystem, so Start doesn't open a console.
        & $cargo rustc @options -p kaf-app-gpui --bin kaf-app-gpui -- -C link-arg=/SUBSYSTEM:WINDOWS -C link-arg=/ENTRY:mainCRTStartup
        if ($LASTEXITCODE -ne 0) { throw "Cargo desktop build failed ($LASTEXITCODE)." }
    } finally { Pop-Location }

    $bin = Join-Path $targetDir "$target\release"
    [IO.File]::Copy((Join-Path $bin 'kaf.exe'), (Join-Path $stage 'kaf.exe'))
    [IO.File]::Copy((Join-Path $bin 'kaf-app-gpui.exe'), (Join-Path $stage 'kaf-desktop.exe'))
    $package = Join-Path $work 'kaf-desktop-x64.msix'
    & $makeAppx pack /no /d $stage /p $package
    if ($LASTEXITCODE -ne 0) { throw "MakeAppx pack failed ($LASTEXITCODE)." }
    $null = [IO.Directory]::CreateDirectory([IO.Path]::GetDirectoryName($output))
    [IO.File]::Move($package, $output)
    Write-Output $output
} finally {
    if (Test-Path -LiteralPath $work) {
        Remove-Item -LiteralPath $work -Recurse -Force -ErrorAction Continue
    }
}
