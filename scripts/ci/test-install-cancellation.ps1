#Requires -Version 5.1
# Stop the real installer transaction at write boundaries without accessing HKCU.
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

function Read-Statements($path) {
    $tokens = $errors = $null
    $ast = [Management.Automation.Language.Parser]::ParseFile($path, [ref]$tokens, [ref]$errors)
    if ($errors.Count) { throw ($errors | Out-String) }
    $ast.EndBlock.Statements
}

$fixtures = Read-Statements (Join-Path $PSScriptRoot 'test-path-update.ps1')
$fixtureSource = ($fixtures | Where-Object {
    $_ -is [Management.Automation.Language.TypeDefinitionAst] -and $_.Name -in 'RegistryKeyFixture', 'RegistryRootFixture'
} | ForEach-Object { $_.Extent.Text }) -join [Environment]::NewLine
$names = 'Fail', 'Read-UserPath', 'Test-InstallPathEntry', 'Test-RegistryValue', 'Test-PathSnapshot',
    'Update-UserPath', 'New-KafSibling', 'Set-KafExecutable', 'Restore-KafExecutable',
    'Get-KafFileId', 'Get-KafGuard', 'Remove-KafHandle', 'Initialize-KafSetup', 'Invoke-KafTransaction'
$functions = @{}
foreach ($fn in Read-Statements (Join-Path $PSScriptRoot '../../packaging/install.ps1')) {
    if ($fn -isnot [Management.Automation.Language.FunctionDefinitionAst] -or $fn.Name -notin $names) { continue }
    if ($fn.Extent.Text -match 'Microsoft\.Win32\.Registry') { throw "Unexpected HKCU access in $($fn.Name)" }
    $functions.Add($fn.Name, $fn)
}

function Assert-Equal($actual, $expected, [string]$what) {
    if ($actual -cne $expected) { throw "$what - expected '$expected', got '$actual'." }
}

$work = Join-Path ([IO.Path]::GetTempPath()) ('kaf-cancel-' + [guid]::NewGuid().ToString('N'))
try {
    $null = [IO.Directory]::CreateDirectory($work)
    $source = Join-Path $work 'source.exe'
    [IO.File]::WriteAllText($source, 'replacement')
    foreach ($case in 'swap fresh', 'swap upgrade', 'commit install', 'commit uninstall', 'snapshot install', 'snapshot uninstall') {
        $operation, $variant = $case -split ' '
        $remove = $variant -eq 'uninstall'
        $hadExe = $remove -or $variant -eq 'upgrade' -or $operation -eq 'commit'
        $dir = Join-Path $work $case
        $null = [IO.Directory]::CreateDirectory($dir)
        $exe = Join-Path $dir 'kaf.exe'
        if ($hadExe) { [IO.File]::WriteAllText($exe, 'original') }

        # Inject only a barrier; the installer performs all writes and undo.
        $gate = '[void]$reached.Set(); if (-not $release.WaitOne(15000)) { throw "Gate timed out." }'
        switch ($operation) {
            swap {
                $fn = $functions['Set-KafExecutable']
                $offset = $fn.Body.EndBlock.Statements[-1].Extent.StartOffset
            }
            commit {
                $fn = $functions['Update-UserPath']
                $returns = @($fn.FindAll({ param($x)
                    $x -is [Management.Automation.Language.ReturnStatementAst] -and $x.Extent.Text -eq 'return $true'
                }, $true))
                Assert-Equal $returns.Count 1 'successful PATH return'
                $offset = $returns[0].Parent.Statements[-2].Extent.StartOffset
            }
            snapshot {
                $fn = $functions['Test-PathSnapshot']
                $offset = $fn.Body.Extent.StartOffset + 1
                $gate = 'if ((++$shared.Snapshots) -eq 2) { ' + $gate + ' }'
            }
        }
        $nl = [Environment]::NewLine
        $definitions = foreach ($definition in $functions.Values) {
            if ($definition -eq $fn) {
                $fn.Extent.Text.Insert($offset - $fn.Extent.StartOffset, $nl + $gate + $nl)
            } else { $definition.Extent.Text }
        }
        $reached = [Threading.ManualResetEvent]::new($false)
        $release = [Threading.ManualResetEvent]::new($false)
        $ps = [PowerShell]::Create()
        $shared = [hashtable]::Synchronized(@{ Snapshots = 0 })
        try {
            $code = @'
param($shared, $reached, $release, $InstallDir, $Source, $Remove)
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
'@ + $nl + $fixtureSource + $nl + ($definitions -join $nl) + $nl + @'
function Get-KafVersion { 'kaf fixture' }
$exe = Join-Path $InstallDir 'kaf.exe'
if ([Environment]::OSVersion.Platform -eq 'Win32NT') { Initialize-KafSetup }
$registry = [RegistryRootFixture]::new()
if ($Remove) {
    $registry.Environment.SetValue('Path', $InstallDir, 'ExpandString')
    $registry.Owners.SetValue($InstallDir, $InstallDir, 'String')
    $registry.Owners.SetValue('', 'created', 'String')
}
$registry.Environment.SetCalls = $registry.Owners.SetCalls = 0
$shared.Registry = $registry
Invoke-KafTransaction $registry $Source -Remove:$Remove
'@
            $null = $ps.AddScript($code).AddArgument($shared).AddArgument($reached).AddArgument($release)
            $null = $ps.AddArgument($dir).AddArgument($source).AddArgument($remove)
            $run = $ps.BeginInvoke()
            if (-not $reached.WaitOne(15000)) { throw "$case did not reach the barrier: $($ps.Streams.Error | Out-String)" }
            $key = $shared.Registry.Environment
            $owners = $shared.Registry.Owners
            $committed = $operation -eq 'commit'
            $pathWrites = [int]$committed
            Assert-Equal ($key.SetCalls + $key.DeleteCalls) $pathWrites "$case actual PATH writes at stop"
            if ($remove) {
                Assert-Equal ([IO.File]::Exists($exe)) $false "$case binary moved"
                Assert-Equal $owners.DeleteCalls 2 "$case owner and marker deleted"
            } else {
                Assert-Equal ([IO.File]::ReadAllText($exe)) 'replacement' "$case binary swapped"
                Assert-Equal $owners.SetCalls (2 * [int]($operation -ne 'swap')) "$case owner and marker writes"
            }
            if (-not $remove -and $operation -ne 'swap' -and [Environment]::OSVersion.Platform -eq 'Win32NT') {
                try {
                    $writer = [IO.File]::Open($exe, 'Open', 'Write', [IO.FileShare]'ReadWrite, Delete')
                    $writer.Dispose()
                    throw "$case allowed a writer during the PATH update."
                } catch [IO.IOException] { }
            }
            Assert-Equal ($key.Values.ContainsKey('Path')) ($committed -ne $remove) "$case PATH state at stop"
            $hasMarkers = -not $remove -and $operation -ne 'swap'
            Assert-Equal $owners.ValueCount (2 * [int]$hasMarkers) "$case markers at stop"
            $stop = $ps.BeginStop($null, $null)
            Assert-Equal $ps.InvocationStateInfo.State 'Stopping' "$case stop requested before releasing gate"
            $null = $release.Set()
            if (-not $stop.AsyncWaitHandle.WaitOne(15000) -or -not $run.AsyncWaitHandle.WaitOne(15000)) { throw "$case did not stop" }
            $ps.EndStop($stop)
            try { $null = $ps.EndInvoke($run); throw "$case completed instead of stopping" }
            catch [Management.Automation.PipelineStoppedException] { }

            $hasExe = if ($committed) { -not $remove } else { $hadExe }
            Assert-Equal ([IO.Directory]::GetFileSystemEntries($dir).Length) ([int]$hasExe) "$case no staged or backup files"
            if ($hasExe) {
                $bytes = if ($committed) { 'replacement' } else { 'original' }
                Assert-Equal ([IO.File]::ReadAllText($exe)) $bytes "$case surviving binary"
            }
            $hasPath = $committed -ne $remove
            Assert-Equal $key.ValueCount ([int]$hasPath) "$case PATH existence"
            Assert-Equal $owners.ValueCount (2 * [int]$hasPath) "$case owner and marker count"
            if ($hasPath) {
                Assert-Equal $key.Values['Path'] $dir "$case PATH text"
                Assert-Equal $key.Kinds['Path'] 'ExpandString' "$case PATH kind"
                Assert-Equal $owners.Values[$dir] $dir "$case directory owner"
                Assert-Equal $owners.Values[''] 'created' "$case creation marker"
                Assert-Equal $owners.Kinds[$dir] 'String' "$case owner kind"
                Assert-Equal $owners.Kinds[''] 'String' "$case creation marker kind"
            }
            Assert-Equal ($key.SetCalls + $key.DeleteCalls) $pathWrites "$case final PATH writes"
            if ($ps.Streams.Error.Count -or $ps.Streams.Warning.Count) {
                throw "$case emitted errors or warnings: $($ps.Streams.Error); $($ps.Streams.Warning)"
            }
        } finally {
            $null = $release.Set()
            $ps.Dispose()
            $release.Dispose()
            $reached.Dispose()
        }
    }
    'Installer cancellation checks passed.'
} finally { [IO.Directory]::Delete($work, $true) }
