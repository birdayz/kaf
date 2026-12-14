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
$windows = [Environment]::OSVersion.Platform -eq 'Win32NT'
$nl = [Environment]::NewLine

$work = Join-Path ([IO.Path]::GetTempPath()) ('kaf-cancel-' + [guid]::NewGuid().ToString('N'))
try {
    $null = [IO.Directory]::CreateDirectory($work)
    $source = Join-Path $work 'source.exe'
    [IO.File]::WriteAllText($source, 'replacement')
    foreach ($case in 'swap fresh', 'swap upgrade', 'commit install', 'commit uninstall',
        'snapshot install', 'snapshot uninstall', 'rollback fresh', 'rollback upgrade',
        'undo upgrade', 'timeout upgrade') {
        $operation, $variant = $case -split ' '
        $undo = $operation -eq 'undo'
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
            undo {
                # The PATH write and first undo failed; the marker still needs undo.
                $fn = $functions['Update-UserPath']
                $fault = $fn.Find({ param($x)
                    $x -is [Management.Automation.Language.AssignmentStatementAst] -and $x.Extent.Text -eq '$ownerUndoFailed = $true'
                }, $true)
                $offset = $fault.Extent.StartOffset
            }
            timeout {
                # The timeout fired and the final HasExited check found a live child.
                $fn = $functions['Wait-KafProbe']
                $kill = $fn.Find({ param($x)
                    $x -is [Management.Automation.Language.InvokeMemberExpressionAst] -and $x.Extent.Text -eq '$process.Kill()'
                }, $true)
                $offset = $kill.Extent.StartOffset
            }
            rollback {
                $fn = $functions['Invoke-KafTransaction']
                $disposition = if ($windows) { 'MarkForDeletion\(\$file\.SafeFileHandle\)' } else { '\[IO\.File\]::Delete\(\$exe\)' }
                $writes = @($fn.FindAll({ param($x)
                    $x -is [Management.Automation.Language.InvokeMemberExpressionAst] -and $x.Extent.Text -match $disposition
                }, $true))
                Assert-Equal $writes.Count 1 'rollback disposition'
                $offset = $writes[0].Extent.StartOffset
            }
        }
        $definitions = foreach ($definition in $functions.Values) {
            if ($definition -eq $fn) {
                $fn.Extent.Text.Insert($offset - $fn.Extent.StartOffset, $nl + $gate + $nl)
            } elseif ($definition.Name -eq 'Invoke-KafWindowsChange') {
                $notify = '[Kaf.InstallerV1]::NotifyEnvironment()'
                if (-not $definition.Extent.Text.Contains($notify)) { throw 'Missing environment notification call' }
                # On this worker a second release must fail: the broadcaster
                # must not own the mutex while notifying other applications.
                $definition.Extent.Text.Replace($notify, 'try { $mutex.ReleaseMutex() } catch [ApplicationException] { $shared.Notifications++ }')
            } else { $definition.Extent.Text }
        }
        $reached = [Threading.ManualResetEvent]::new($false)
        $release = [Threading.ManualResetEvent]::new($false)
        $ps = [PowerShell]::Create()
        $shared = [hashtable]::Synchronized(@{ Snapshots = 0; Notifications = 0 })
        try {
            $code = @'
[CmdletBinding()]
param($shared, $reached, $release, $InstallDir, $Source, $Remove, $Operation)
$shared.Command = $PSCmdlet
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
'@ + $nl + $fixtureSource + $nl + ($definitions -join $nl) + $nl + @'
function Get-KafVersion {
    if ($Operation -eq 'rollback') { throw 'simulated version probe failure' }
    if ($Operation -eq 'timeout') {
        $shared.Probe = [ProbeProcessFixture]::new()
        return Wait-KafProbe $shared.Probe ([pscustomobject]@{ ElapsedMilliseconds = 10000 })
    }
    'kaf fixture'
}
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
if ($Operation -eq 'undo') {
    $registry.Environment.BeforeSet = { throw 'simulated PATH write failure' }
    $registry.Owners.BeforeDelete = {
        $shared.Registry.Owners.BeforeDelete = $null
        throw 'simulated owner undo failure'
    }
}
$mutex = [Threading.Mutex]::new()
Invoke-KafWindowsChange $registry $mutex $Source -Remove:$Remove
'@
            $null = $ps.AddScript($code).AddArgument($shared).AddArgument($reached).AddArgument($release)
            $null = $ps.AddArgument($dir).AddArgument($source).AddArgument($remove).AddArgument($operation)
            $run = $ps.BeginInvoke()
            if (-not $reached.WaitOne(15000)) { throw "$case did not reach the barrier: $($ps.Streams.Error | Out-String)" }
            $key = $shared.Registry.Environment
            $owners = $shared.Registry.Owners
            $committed = $operation -eq 'commit'
            $pathWrites = [int]($committed -or $undo)
            Assert-Equal ($key.SetCalls + $key.DeleteCalls) $pathWrites "$case actual PATH writes at stop"
            if ($remove) {
                Assert-Equal ([IO.File]::Exists($exe)) $false "$case binary moved"
                Assert-Equal $owners.DeleteCalls 2 "$case owner and marker deleted"
            } else {
                $stream = [IO.File]::Open($exe, 'Open', 'Read', [IO.FileShare]'ReadWrite, Delete')
                $reader = [IO.StreamReader]::new($stream)
                try { Assert-Equal ($reader.ReadToEnd()) 'replacement' "$case binary swapped" }
                finally { $reader.Dispose() }
                Assert-Equal $owners.SetCalls (2 * [int]($operation -in 'commit', 'snapshot', 'undo')) "$case owner and marker writes"
            }
            if (-not $remove -and $operation -in 'commit', 'snapshot' -and $windows) {
                Assert-ExecutableProtected $exe
                Assert-Equal ([IO.File]::ReadAllText($exe)) 'replacement' "$case guarded pathname"
            }
            Assert-Equal ($key.Values.ContainsKey('Path')) ($committed -ne $remove) "$case PATH state at stop"
            $hasMarkers = -not $remove -and $operation -in 'commit', 'snapshot', 'undo'
            Assert-Equal $owners.ValueCount (2 * [int]$hasMarkers) "$case markers at stop"
            $stop = $ps.BeginStop($null, $null)
            $clock = [Diagnostics.Stopwatch]::StartNew()
            while (-not $shared.Command.Stopping) {
                if ($clock.ElapsedMilliseconds -ge 5000) { throw "$case did not receive cancellation" }
                [Threading.Thread]::Sleep(10)
            }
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
            Assert-Equal $owners.ValueCount (2 * [int]$hasPath + [int]$undo) "$case owner and marker count"
            if ($undo) {
                Assert-Equal $owners.DeleteCalls 2 "$case attempts both undos"
                Assert-Equal $owners.Values[$dir] $dir "$case only failed undo remains"
            }
            if ($operation -eq 'timeout') {
                Assert-Equal $shared.Probe.KillCalls 1 "$case killed the probe"
                Assert-Equal $shared.Probe.WaitCalls 1 "$case waited for the probe"
                Assert-Equal $shared.Probe.WaitMs 5000 "$case bounded wait"
                Assert-Equal $shared.Probe.DisposeCalls 1 "$case disposed the probe"
            }
            if ($hasPath) {
                Assert-Equal $key.Values['Path'] $dir "$case PATH text"
                Assert-Equal $key.Kinds['Path'] 'ExpandString' "$case PATH kind"
                Assert-Equal $owners.Values[$dir] $dir "$case directory owner"
                Assert-Equal $owners.Values[''] 'created' "$case creation marker"
                Assert-Equal $owners.Kinds[$dir] 'String' "$case owner kind"
                Assert-Equal $owners.Kinds[''] 'String' "$case creation marker kind"
            }
            Assert-Equal ($key.SetCalls + $key.DeleteCalls) $pathWrites "$case final PATH writes"
            Assert-Equal $shared.Notifications ([int]$committed) "$case PATH notifications"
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
