#Requires -Version 5.1
# Exercise the installer PATH logic without running the installer or accessing HKCU.
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

$installer = Join-Path (Join-Path $PSScriptRoot '../..') 'packaging/install.ps1'
$tokens = $errors = $null
$ast = [System.Management.Automation.Language.Parser]::ParseFile($installer, [ref]$tokens, [ref]$errors)
if ($errors.Count) { throw ($errors | Out-String) }
$functions = @{}
foreach ($name in @('Fail', 'Read-UserPath', 'Test-InstallPathEntry', 'Test-RegistryValue', 'Test-PathSnapshot', 'Update-UserPath',
    'New-KafSibling', 'Set-KafExecutable', 'Get-KafVersion', 'Read-KafProbe', 'Wait-KafProbe',
    'Initialize-KafSetup', 'Get-KafFingerprint', 'Enter-KafGuard', 'Invoke-KafTransaction', 'Invoke-KafWindowsChange')) {
    $definitions = @($ast.EndBlock.Statements | Where-Object {
        $_ -is [System.Management.Automation.Language.FunctionDefinitionAst] -and $_.Name -ceq $name
    })
    if ($definitions.Count -ne 1) { throw "Expected one installer function named $name." }
    $source = $definitions[0].Extent.Text
    if ($source -match 'Microsoft\.Win32\.Registry') { throw "Installer function $name accesses the registry directly." }
    $functions.Add($name, $definitions[0])
    . ([scriptblock]::Create($source))
}

class RegistryKeyFixture {
    [hashtable]$Values = [hashtable]::new([StringComparer]::OrdinalIgnoreCase)
    [hashtable]$Kinds = [hashtable]::new([StringComparer]::OrdinalIgnoreCase)
    [int]$PathReads
    [int]$SetCalls
    [int]$ConflictingReads
    [int]$DeleteCalls
    [int]$ValueCount
    [scriptblock]$BeforeSet
    [string]$SetFaultName
    [bool]$MatchSetFaultName
    [scriptblock]$BeforeDelete

    [string[]]GetValueNames() { return @($this.Values.Keys) }
    [string]GetValueKind([string]$name) { return $this.Kinds[$name] }
    [object]GetValue([string]$name, [object]$fallback, [string]$options) {
        if ($options -cne 'DoNotExpandEnvironmentNames') { throw 'Fixture requires raw registry reads.' }
        if (!$this.Values.ContainsKey($name)) { return $fallback }
        $snapshot = $this.Values[$name]
        if ($name -eq 'Path') {
            $this.PathReads++
            if ($this.ConflictingReads -gt 0) {
                # The read returns the old value; an external writer changes it before the next read.
                $this.ConflictingReads--
                $this.Values[$name] = "$snapshot;external-$($this.PathReads)"
            }
        }
        return $snapshot
    }
    [void]SetValue([string]$name, [object]$value, [string]$kind) {
        $this.SetCalls++
        if ($this.BeforeSet -and (-not $this.MatchSetFaultName -or $name -ceq $this.SetFaultName)) {
            $callback = $this.BeforeSet
            $this.BeforeSet = $null # Inject a single failure, not a failure of the rollback too.
            & $callback $name
        }
        $this.Values[$name] = $value
        $this.Kinds[$name] = $kind
        $this.ValueCount = $this.Values.Count
    }
    [void]DeleteValue([string]$name) { $this.DeleteValue($name, $true) }
    [void]DeleteValue([string]$name, [bool]$mustExist) {
        $this.DeleteCalls++
        if ($mustExist -and !$this.Values.ContainsKey($name)) { throw "Unknown fixture value $name." }
        if ($this.BeforeDelete) { & ($this.BeforeDelete) $name }
        $this.Values.Remove($name)
        $this.Kinds.Remove($name)
        $this.ValueCount = $this.Values.Count
    }
    [void]Dispose() { }
}

class RegistryRootFixture {
    [RegistryKeyFixture]$Environment = [RegistryKeyFixture]::new()
    [RegistryKeyFixture]$Owners = [RegistryKeyFixture]::new()
    [scriptblock]$BeforeOpenOwners

    [RegistryKeyFixture]OpenSubKey([string]$name, [bool]$writable) {
        if ($name -ne 'Software\Kaf\Installer\Path') { throw "Unexpected fixture registry key $name." }
        if ($this.BeforeOpenOwners) { & ($this.BeforeOpenOwners) }
        return $this.Owners
    }
    [RegistryKeyFixture]CreateSubKey([string]$name) {
        if ($name -eq 'Environment') { return $this.Environment }
        return $this.OpenSubKey($name, $true)
    }
}

function Assert-Equal($actual, $expected, [string]$what) {
    $equal = if ($expected -is [string]) { [StringComparer]::Ordinal.Equals($actual, $expected) } else { $actual -ceq $expected }
    if (-not $equal) { throw ("{0}: expected '{1}', got '{2}'." -f $what, $expected, $actual) }
}

# The transaction checks the file, but fixtures never execute their dummy binaries.
function Get-KafVersion { return 'kaf fixture' }

function Assert-Throws([scriptblock]$action, [string]$message) {
    try { $null = & $action } catch {
        if ($_.Exception.Message.Contains($message)) { return }
        throw
    }
    throw "Expected error: $message"
}

# Like Diagnostics.Process, this must use direct .NET methods. PowerShell
# class methods themselves can be cancelled in the middle of probe cleanup.
Add-Type -TypeDefinition @'
public class ProbeProcessFixture {
    public bool HasExited, FailKill, ExitDuringKill, Reaped = true;
    public int KillCalls, WaitCalls, WaitMs, ExitCode, DisposeCalls;
    public System.IO.StreamReader StandardOutput;

    public bool Start() { return true; }
    public void Dispose() { DisposeCalls++; }
    public void Kill() {
        KillCalls++;
        if (ExitDuringKill) HasExited = true;
        if (FailKill || ExitDuringKill) throw new System.IO.IOException("simulated kill failure");
    }
    public bool WaitForExit(int milliseconds) {
        WaitCalls++;
        WaitMs = milliseconds;
        return Reaped;
    }
}
'@

& {
    $exe = 'C:\kaf probe test\kaf.exe'
    foreach ($case in @('running deadline', 'exit race', 'grace deadline', 'late success', 'overflow and kill failure', 'overflow and reap timeout')) {
        $clock = [pscustomobject]@{ ElapsedMilliseconds = 9999; Reads = 0 }
        $process = [ProbeProcessFixture]::new()
        $stream = [IO.MemoryStream]::new()
        $process.StandardOutput = [IO.StreamReader]::new($stream)
        $process.FailKill = $case -eq 'overflow and kill failure'
        $process.ExitDuringKill = $case -eq 'exit race'
        $process.Reaped = $case -ne 'overflow and reap timeout'
        if ($case -eq 'grace deadline') { $process.HasExited = $true }
        if ($case -eq 'late success') { $clock.ElapsedMilliseconds = 9998 }

        function Read-KafProbe($reader, $buffer) {
            $clock.Reads++
            switch ($case) {
                { $_ -in 'running deadline', 'exit race' } {
                    if ($clock.Reads -ne 1) { throw 'Read at the running deadline.' }
                    $clock.ElapsedMilliseconds = 10000
                    return 0
                }
                'grace deadline' {
                    if ($clock.Reads -gt 2) { throw 'Read at the grace deadline.' }
                    $clock.ElapsedMilliseconds = 11997 + $clock.Reads
                    return 0
                }
                'late success' {
                    if ($clock.Reads -eq 1) {
                        $clock.ElapsedMilliseconds = 9999
                        $process.HasExited = $true
                        return 0
                    }
                    if ($clock.Reads -eq 2) {
                        $clock.ElapsedMilliseconds = 11998
                        $bytes = [Text.Encoding]::UTF8.GetBytes('kaf fixture' + [Environment]::NewLine)
                        [Array]::Copy($bytes, $buffer, $bytes.Length)
                        return $bytes.Length
                    }
                    return -1
                }
                default {
                    if ($clock.Reads -gt 1024) { throw 'Expected the output cap to stop the probe.' }
                    return $buffer.Length
                }
            }
        }
        switch ($case) {
            { $_ -in 'running deadline', 'exit race' } {
                try {
                    $null = Wait-KafProbe $process $clock
                    throw 'Expected a version check timeout.'
                } catch {
                    Assert-Equal $_.Exception.Message "kaf installer: version check timed out for $exe" "$case - no secondary shutdown error"
                }
                Assert-Equal $clock.Reads 1 'running deadline: reads just before 10s'
                Assert-Equal $process.KillCalls 1 "$case - attempts kill"
                Assert-Equal $process.WaitCalls 1 "$case - reaps once"
                Assert-Equal $process.WaitMs 5000 "$case - reaps with a bound"
            }
            'grace deadline' {
                Assert-Throws { Wait-KafProbe $process $clock } "version check timed out reading output from $exe"
                Assert-Equal $clock.Reads 2 'grace deadline: reads just before 2s'
                Assert-Equal $process.KillCalls 0 'grace deadline: already exited'
            }
            'late success' {
                Assert-Equal (Wait-KafProbe $process $clock) 'kaf fixture' 'late exit gets a separate grace period'
                Assert-Equal $clock.Reads 3 'late exit: reads output and EOF in grace period'
            }
            default {
                $shutdown = if ($process.FailKill) { 'simulated kill failure' } else { "version check timed out; close $exe and retry" }
                try {
                    $null = Wait-KafProbe $process $clock
                    throw 'Expected combined probe failure.'
                } catch {
                    $message = $_.Exception.Message
                    $original = $message.IndexOf("version output exceeds 1 MiB for $exe", [StringComparison]::Ordinal)
                    $stop = $message.IndexOf('could not stop', [StringComparison]::Ordinal)
                    if ($original -lt 0 -or $stop -le $original -or $message.IndexOf($shutdown, [StringComparison]::Ordinal) -le $stop) { throw }
                }
                Assert-Equal $process.KillCalls 1 'overflow: attempts shutdown'
                Assert-Equal $process.WaitCalls ([int](-not $process.FailKill)) 'overflow: waits only after successful kill'
                Assert-Equal $process.WaitMs (5000 * $process.WaitCalls) 'overflow: bounded reap'
            }
        }
        Assert-Equal $process.DisposeCalls 1 "$case - process disposed"
        Assert-Equal $stream.CanRead $false "$case - reader disposed"
    }
}

$InstallDir = 'C:\kaf test'
$owners = [RegistryKeyFixture]::new()
$owners.SetValue(('C:\caf' + [char]0x00e9), 'owned', 'String')
Assert-Equal (Test-RegistryValue $owners ('c:\CAF' + [char]0x00e9)) $true 'owner name ignores case'
Assert-Equal (Test-RegistryValue $owners ('C:\cafe' + [char]0x0301)) $false 'owner name preserves code units'
& {
    $InstallDir = 'C:\cafe' + [char]0x0301
    $foreignName = 'C:\caf' + [char]0x00e9
    $key = [RegistryKeyFixture]::new()
    $lookalike = 'Pa' + [char]0x00ad + 'th'
    $key.SetValue($lookalike, 'unrelated', 'String')
    Assert-Equal (Read-UserPath $key).Kind $null 'lookalike name does not make PATH present'
    $key.SetValue('Path', 'original', 'String')
    Assert-Equal (Update-UserPath $key $owners) $true 'foreign Unicode owner does not block install'
    Assert-Equal $owners.Values[$InstallDir] $InstallDir 'distinct owner recorded'
    Assert-Equal (Update-UserPath $key $owners -Remove) $true 'remove the exact owner'
    Assert-Equal $owners.ValueCount 1 'foreign Unicode owner remains'
    Assert-Equal $owners.Values[$foreignName] 'owned' 'foreign Unicode owner unchanged'
    Assert-Equal $key.Values['Path'] 'original' 'removal restores original PATH'
    Assert-Equal $key.Values[$lookalike] 'unrelated' 'lookalike value unchanged'
}

$owners = [RegistryKeyFixture]::new()
$key = [RegistryKeyFixture]::new()
$key.Values['Path'] = 'original;;'
$key.Kinds['Path'] = 'ExpandString'
$key.ConflictingReads = 1
Assert-Equal (Update-UserPath $key $owners) $true 'one conflict: update succeeds after retry'
Assert-Equal $key.PathReads 5 'one conflict: two reads for conflict and three for retry'
Assert-Equal $key.SetCalls 1 'one conflict: only one PATH write'
Assert-Equal $key.Values['Path'] "original;;;external-1;$InstallDir" 'one conflict: outside edit preserved'
Assert-Equal $key.Kinds['Path'] 'ExpandString' 'one conflict: registry kind preserved'
Assert-Equal $owners.Values[$InstallDir] $InstallDir 'one conflict: ownership recorded'

$owners = [RegistryKeyFixture]::new()
$key = [RegistryKeyFixture]::new()
$key.Values['Path'] = 'original'
$key.Kinds['Path'] = 'String'
$key.ConflictingReads = 20 # More than the retry bound, but finite even if the installer loses its bound.
Assert-Throws { Update-UserPath $key $owners } 'user PATH kept changing; retry the operation'
Assert-Equal $key.PathReads 10 'repeated conflicts: five read/check pairs'
Assert-Equal $key.SetCalls 0 'repeated conflicts: no PATH writes'
Assert-Equal ($owners.SetCalls + $owners.DeleteCalls) 0 'repeated conflicts: no ownership writes'
$externalPath = 'original;' + ((1..10 | ForEach-Object { "external-$_" }) -join ';')
Assert-Equal $key.Values['Path'] $externalPath 'repeated conflicts: all outside edits preserved'

$owners = [RegistryKeyFixture]::new()
$key = [RegistryKeyFixture]::new() # Initially absent PATH: the append reserves both ownership values.
$key.BeforeSet = {
    if ($owners.Values[$InstallDir] -cne $InstallDir -or $owners.Values[''] -cne 'created') {
        throw 'Expected both ownership values before the PATH write.'
    }
    throw [IO.IOException]::new('simulated PATH registry write failure')
}.GetNewClosure()
Assert-Throws { Update-UserPath $key $owners } 'simulated PATH registry write failure'
Assert-Equal $key.SetCalls 1 'write failure: reached the PATH write'
Assert-Equal ($key.Values.ContainsKey('Path')) $false 'write failure: PATH remains absent'
Assert-Equal $owners.Values.Count 0 'write failure: both ownership values rolled back'

# An external writer creates PATH after kaf's initial check but during the first owner write.
$owners = [RegistryKeyFixture]::new()
$key = [RegistryKeyFixture]::new()
$owners.BeforeSet = {
    $key.Values['Path'] = 'external;;'
    $key.Kinds['Path'] = 'String'
}.GetNewClosure()
Assert-Equal (Update-UserPath $key $owners) $true 'owner write race: succeeds after retry'
Assert-Equal $key.SetCalls 1 'owner write race: no stale PATH write'
Assert-Equal $key.Values['Path'] "external;;;$InstallDir" 'owner write race: external PATH preserved'
Assert-Equal $key.Kinds['Path'] 'String' 'owner write race: external PATH kind preserved'
Assert-Equal $owners.ValueCount 1 'owner write race: speculative created marker rolled back'
Assert-Equal $owners.Values[$InstallDir] $InstallDir 'owner write race: final token owned'

foreach ($race in @('unicode', 'kind', 'external owner')) {
    $key = [RegistryKeyFixture]::new()
    $owners = [RegistryKeyFixture]::new()
    $original = 'C:\caf' + [char]0x00e9
    $outside = 'C:\cafe' + [char]0x0301
    if ($race -eq 'kind') { $original = $outside = '%USERPROFILE%\bin' }
    if ($race -eq 'external owner') { $outside = "external;;$InstallDir" }
    $kind = if ($race -eq 'kind') { 'ExpandString' } else { 'String' }
    if ($race -ne 'external owner') { $key.SetValue('Path', $original, 'String') }
    $key.SetCalls = 0
    $owners.BeforeSet = {
        $key.Values['Path'] = $outside
        $key.Kinds['Path'] = $kind
    }.GetNewClosure()
    $append = $race -ne 'external owner'
    $expected = if ($append) { "$outside;$InstallDir" } else { $outside }
    Assert-Equal (Update-UserPath $key $owners) $append "$race race: PATH change status"
    Assert-Equal $key.SetCalls ([int]$append) "$race race: no stale PATH write"
    Assert-Equal $key.Values['Path'] $expected "$race race: raw external edit preserved"
    Assert-Equal $key.Kinds['Path'] $kind "$race race: external kind preserved"
    Assert-Equal $owners.ValueCount ([int]$append) "$race race: only actual appends are owned"
    if (-not $append) {
        Assert-Equal (Update-UserPath $key $owners -Remove) $false 'outside token cannot be uninstalled'
        Assert-Equal $key.Values['Path'] $outside 'outside token remains after uninstall'
    }
}

# An external writer appends a token just as kaf removes the last owned directory.
$owners = [RegistryKeyFixture]::new()
$key = [RegistryKeyFixture]::new()
$null = Update-UserPath $key $owners
$owners.BeforeDelete = {
    param($name)
    if ($name -cne $InstallDir) { return }
    $owners.BeforeDelete = $null
    $key.Values['Path'] += ';external;;'
}.GetNewClosure()
Assert-Equal (Update-UserPath $key $owners -Remove) $true 'owner delete race: succeeds after retry'
Assert-Equal $key.DeleteCalls 0 'owner delete race: no stale PATH deletion'
Assert-Equal $key.Values['Path'] 'external;;' 'owner delete race: external append preserved'
Assert-Equal $key.Kinds['Path'] 'ExpandString' 'owner delete race: PATH kind preserved'
Assert-Equal $owners.ValueCount 0 'owner delete race: ownership cleared'

$owners = [RegistryKeyFixture]::new()
$key = [RegistryKeyFixture]::new()
$owners.SetValue('', 'unrelated', 'String')
$owners.SetCalls = 0
Assert-Throws { Update-UserPath $key $owners } 'unexpected kaf PATH ownership marker'
Assert-Equal ($key.SetCalls + $key.DeleteCalls) 0 'foreign marker: absent PATH untouched'
Assert-Equal ($owners.SetCalls + $owners.DeleteCalls) 0 'foreign marker: ownership untouched'
Assert-Equal $owners.Values[''] 'unrelated' 'foreign marker: value preserved'

foreach ($ambiguous in @($false, $true)) {
    $key = [RegistryKeyFixture]::new()
    $owners = [RegistryKeyFixture]::new()
    $original = if ($ambiguous) { "$InstallDir;$InstallDir" } else { $InstallDir }
    $key.SetValue('Path', $original, 'ExpandString')
    $owners.SetValue($InstallDir, $InstallDir, 'String')
    $defaultBytes = [byte[]](0, 0x63, 0xff, 0x0d)
    $owners.SetValue('', $defaultBytes.Clone(), 'Binary')
    $changed = & { $WarningPreference = 'Stop'; Update-UserPath $key $owners -Remove }
    Assert-Equal $changed (-not $ambiguous) 'remove with unrelated unnamed value'
    $expected = if ($ambiguous) { $original } else { '' }
    Assert-Equal $key.Values['Path'] $expected 'only an unambiguous entry is removed'
    Assert-Equal $key.Kinds['Path'] 'ExpandString' 'unowned PATH value stays present with its kind'
    Assert-Equal $owners.ValueCount 1 'only the unrelated unnamed value remains'
    Assert-Equal $owners.Kinds[''] 'Binary' 'unnamed value kind preserved'
    Assert-Equal ([Convert]::ToBase64String($owners.Values[''])) ([Convert]::ToBase64String($defaultBytes)) 'unnamed value bytes preserved'
}

foreach ($foreign in @('named kind', 'named text', 'unnamed kind', 'unnamed text')) {
    $key = [RegistryKeyFixture]::new()
    $owners = [RegistryKeyFixture]::new()
    $named = $foreign.StartsWith('named')
    $name = if ($named) { $InstallDir } else { '' }
    $value = if ($named) { $InstallDir } else { 'created' }
    $kind = if ($foreign.EndsWith('kind')) { 'ExpandString' } else { 'String' }
    if ($foreign -eq 'named text') { $value += '-foreign' }
    if ($foreign -eq 'unnamed text') { $value = 'creat' + [char]0x00ad + 'ed' }
    $owners.SetValue($name, $value, $kind)
    $owners.SetCalls = 0
    Assert-Throws { Update-UserPath $key $owners } 'unexpected kaf PATH ownership marker'
    Assert-Equal ($owners.SetCalls + $owners.DeleteCalls + $key.SetCalls) 0 "$foreign - no writes on rejection"
    $key.SetValue('Path', $InstallDir, 'ExpandString')
    Assert-Equal (Update-UserPath $key $owners) $false "$foreign - already-present token is not adopted"
    if (-not $named) { $owners.SetValue($InstallDir, $InstallDir, 'String') }
    Assert-Equal (Update-UserPath $key $owners -Remove) (-not $named) "$foreign - only real ownership permits removal"
    $expected = if ($named) { $InstallDir } else { '' }
    Assert-Equal $key.Values['Path'] $expected "$foreign - raw PATH preserved or emptied"
    Assert-Equal $key.Kinds['Path'] 'ExpandString' "$foreign - PATH kind unchanged"
    Assert-Equal $owners.Values[$name] $value "$foreign - metadata preserved"
    Assert-Equal $owners.Kinds[$name] $kind "$foreign - metadata kind preserved"
}

# A retry can refresh a stale directory marker using a different spelling.
# If PATH cannot be written, restore the spelling and keep the original marker.
$key = [RegistryKeyFixture]::new()
$owners = [RegistryKeyFixture]::new()
$owners.SetValue($InstallDir, $InstallDir.ToUpperInvariant(), 'String')
$owners.SetValue('', 'created', 'String')
$key.BeforeSet = { throw 'original PATH write failure' }
Assert-Throws { Update-UserPath $key $owners } 'original PATH write failure'
Assert-Equal $owners.Values[$InstallDir] $InstallDir.ToUpperInvariant() 'original owner spelling restored'
Assert-Equal $owners.Values[''] 'created' 'pre-existing creation marker retained'
Assert-Equal $key.ValueCount 0 'failed write leaves PATH absent'

foreach ($rollbackFault in @('write', 'both', 'conflict', 'marker conflict')) {
    $conflict = $rollbackFault.EndsWith('conflict')
    $markerOnly = $rollbackFault -eq 'marker conflict'
    $both = $rollbackFault -eq 'both'
    $key = [RegistryKeyFixture]::new()
    $owners = [RegistryKeyFixture]::new()
    if ($conflict) {
        $owners.BeforeSet = { $key.Values['Path'] = 'outside'; $key.Kinds['Path'] = 'String' }.GetNewClosure()
    } else {
        $key.BeforeSet = { throw 'original PATH write failure' }
    }
    $owners.BeforeDelete = {
        param($name)
        if ($both -or ($markerOnly -and $name -ceq '') -or (-not $markerOnly -and $name -ceq $InstallDir)) {
            throw 'simulated ownership undo failure'
        }
    }.GetNewClosure()
    $output = @(& {
        $WarningPreference = 'Stop'
        $message = if ($conflict) { 'could not roll back kaf PATH ownership' } else { 'original PATH write failure' }
        Assert-Throws { Update-UserPath $key $owners } $message
    } 3>&1)
    Assert-Equal $key.SetCalls ([int](-not $conflict)) 'failed undo: never retry a PATH write'
    Assert-Equal $owners.DeleteCalls 2 'failed first undo does not prevent second undo'
    Assert-Equal ($owners.Values.ContainsKey('')) ($both -or $markerOnly) 'creation marker survives only if its undo fails'
    Assert-Equal ($owners.Values.ContainsKey($InstallDir)) (-not $markerOnly) 'directory owner survives only if its undo fails'
    Assert-Equal $owners.SetCalls 2 'failed undo: never retry ownership writes'
    if ($conflict) { Assert-Equal $key.Values['Path'] 'outside' 'failed undo: external PATH preserved' }
    $warnings = @($output | Where-Object { $_ -is [Management.Automation.WarningRecord] -and $_.Message.Contains('Could not roll back') })
    Assert-Equal $warnings.Count (1 + [int]$both) 'each failed undo warns'
}

function Block-FileDeletion([string]$path, [hashtable]$blocker) {
    $blocker.BytesPath = $path
    if ([Environment]::OSVersion.Platform -eq 'Win32NT') {
        $blocker.Handle = [IO.File]::Open($path, 'Open', 'Read', 'Read') # No FILE_SHARE_DELETE.
    } else {
        # POSIX permits unlinking open files. Occupy the name with a directory
        # and retain the actual bytes inside it for the same failing Delete call.
        [IO.File]::Move($path, "$path.saved")
        $null = [IO.Directory]::CreateDirectory($path)
        $blocker.BytesPath = Join-Path $path 'saved'
        [IO.File]::Move("$path.saved", $blocker.BytesPath)
    }
}

$work = Join-Path ([IO.Path]::GetTempPath()) ('kaf-path-test-' + [guid]::NewGuid().ToString('N'))
try {
    $null = [IO.Directory]::CreateDirectory($work)
    $replacement = Join-Path $work 'source.exe'
    $oldBytes = [byte[]](0x4d, 0x5a, 0, 255, 10)
    $newBytes = [byte[]](0x4d, 0x5a, 0, 254, 13)
    [IO.File]::WriteAllBytes($replacement, $newBytes)
    if ([Environment]::OSVersion.Platform -eq 'Win32NT') { Initialize-KafSetup }
    # Reproduce Windows error 1177: ReplaceFile moved the old executable to
    # the backup but failed before putting the staged replacement in place.
    foreach ($occupied in @('no', 'directory', 'file and staged lock')) { & {
        $blocked = $occupied -ne 'no'
        $lockStaged = $occupied -eq 'file and staged lock'
        $recovery = @{ Backup = $null; Staged = $null; Handle = $null }
        function Set-KafExecutable($staged, $backup, $transaction) {
            [IO.File]::Move($exe, $backup)
            $recovery.Backup = $backup
            $recovery.Staged = $staged
            if ($lockStaged) {
                [IO.File]::WriteAllBytes($exe, [byte[]](42))
                Block-FileDeletion $staged $recovery
            } elseif ($blocked) { $null = [IO.Directory]::CreateDirectory($exe) }
            throw [IO.IOException]::new('partial replacement')
        }
        $InstallDir = Join-Path $work "partial $occupied"
        $null = [IO.Directory]::CreateDirectory($InstallDir)
        $exe = Join-Path $InstallDir 'kaf.exe'
        [IO.File]::WriteAllBytes($exe, $oldBytes)
        $registry = [RegistryRootFixture]::new()
        try {
            $output = @(& {
                $WarningPreference = 'Stop'
                try {
                    $null = Invoke-KafTransaction $registry $replacement
                    throw 'Expected executable recovery failure.'
                } catch {
                    $message = $_.Exception.Message
                    if (!$message.Contains('partial replacement') -or ($blocked -and
                        (!$recovery.Backup -or !$message.Contains("recover the previous executable from $($recovery.Backup)")))) { throw }
                }
            } 3>&1)
            $survivingExe = if ($blocked) { $recovery.Backup } else { $exe }
            Assert-Equal ([Convert]::ToBase64String([IO.File]::ReadAllBytes($survivingExe))) ([Convert]::ToBase64String($oldBytes)) 'partial replacement: original survives'
            Assert-Equal ([IO.Directory]::GetFileSystemEntries($InstallDir).Length) (1 + [int]$blocked + [int]$lockStaged) 'partial replacement: expected survivors'
            if ($lockStaged) {
                $warning = @($output | Where-Object { $_ -is [Management.Automation.WarningRecord] })
                Assert-Equal $warning.Count 1 'partial replacement: staged cleanup warning is nonterminating'
                Assert-Equal $warning[0].Message "Could not remove staged file $($recovery.Staged)" 'partial replacement: warning gives staged path'
                Assert-Equal ([Convert]::ToBase64String([IO.File]::ReadAllBytes($recovery.BytesPath))) ([Convert]::ToBase64String($newBytes)) 'partial replacement: staged bytes survive'
                Assert-Equal ([IO.File]::ReadAllBytes($exe)[0]) 42 'partial replacement: concurrent occupant untouched'
            }
            Assert-Equal ($registry.Environment.SetCalls + $registry.Environment.DeleteCalls) 0 'partial replacement: PATH untouched'
            Assert-Equal ($registry.Owners.SetCalls + $registry.Owners.DeleteCalls) 0 'partial replacement: ownership untouched'
        } finally {
            if ($recovery.Handle) { $recovery.Handle.Dispose() }
        }
    } }

    & {
        $InstallDir = Join-Path $work 'committed backup lock'
        $null = [IO.Directory]::CreateDirectory($InstallDir)
        $exe = Join-Path $InstallDir 'kaf.exe'
        [IO.File]::WriteAllBytes($exe, $oldBytes)
        $registry = [RegistryRootFixture]::new()
        $blocker = @{ Handle = $null; Backup = $null }
        function Get-KafVersion {
            $backups = @([IO.Directory]::GetFiles($InstallDir) | Where-Object { $_ -ne $exe })
            Assert-Equal $backups.Count 1 'upgrade: backup present during version check'
            $blocker.Backup = $backups[0]
            Block-FileDeletion $blocker.Backup $blocker
            return 'kaf fixture'
        }
        try {
            $output = @(& { $WarningPreference = 'Stop'; Invoke-KafTransaction $registry $replacement } 3>&1)
            Assert-Equal $output.Count 2 'upgrade: backup warning and committed result'
            if ($output[0] -isnot [Management.Automation.WarningRecord]) { throw 'Expected backup cleanup warning.' }
            Assert-Equal $output[0].Message "Could not remove backup $($blocker.Backup)" 'upgrade: warning gives backup path'
            Assert-Equal $output[1].PathChanged $true 'upgrade: PATH committed despite blocked cleanup'
            Assert-Equal $output[1].Version 'kaf fixture' 'upgrade: version returned despite blocked cleanup'
            Assert-Equal $registry.Environment.Values['Path'] $InstallDir 'upgrade: registered PATH'
            Assert-Equal $registry.Owners.Values[$InstallDir] $InstallDir 'upgrade: registered owner'
            Assert-Equal ([Convert]::ToBase64String([IO.File]::ReadAllBytes($exe))) ([Convert]::ToBase64String($newBytes)) 'upgrade: new binary committed'
            Assert-Equal ([Convert]::ToBase64String([IO.File]::ReadAllBytes($blocker.BytesPath))) ([Convert]::ToBase64String($oldBytes)) 'upgrade: surviving backup retains old bytes'
        } finally {
            if ($blocker.Handle) { $blocker.Handle.Dispose() }
        }
    }

    foreach ($case in @('fresh install', 'replacement', 'uninstall', 'owner preflight')) {
        $remove = $case -eq 'uninstall'
        $hadExe = $case -ne 'fresh install'
        $InstallDir = Join-Path $work $case
        $exe = Join-Path $InstallDir 'kaf.exe'
        if ($hadExe) {
            $null = [IO.Directory]::CreateDirectory($InstallDir)
            [IO.File]::WriteAllBytes($exe, $oldBytes)
        }

        $registry = [RegistryRootFixture]::new()
        $key = $registry.Environment
        $owners = $registry.Owners
        $other = 'C:\other owned path'
        $owners.SetValue($other, $other, 'String')
        $originalPath = 'original;;'
        if ($remove) {
            $originalPath += ";$InstallDir"
            $owners.SetValue($InstallDir, $InstallDir, 'String')
        }
        $key.SetValue('Path', $originalPath, 'ExpandString')
        $before = [Convert]::ToBase64String($oldBytes)
        $after = if ($remove) { $null } else { [Convert]::ToBase64String($newBytes) }
        $failure = 'simulated PATH registry write failure after file change'
        if ($case -eq 'owner preflight') {
            $failure = 'simulated ownership key open failure'
            $registry.BeforeOpenOwners = {
                if ([Convert]::ToBase64String([IO.File]::ReadAllBytes($exe)) -cne $before -or
                    [IO.Directory]::GetFileSystemEntries($InstallDir).Length -ne 1) {
                    throw 'Installer staged or changed files before opening the ownership key.'
                }
                throw [IO.IOException]::new($failure)
            }.GetNewClosure()
        } else {
            $key.BeforeSet = {
                $actual = if ([IO.File]::Exists($exe)) { [Convert]::ToBase64String([IO.File]::ReadAllBytes($exe)) }
                if ($actual -cne $after) { throw 'Expected the executable change before the PATH write failure.' }
                throw [IO.IOException]::new($failure)
            }.GetNewClosure()
        }
        Assert-Throws {
            if ($remove) { Invoke-KafTransaction $registry -Remove }
            else { Invoke-KafTransaction $registry $replacement }
        } $failure

        Assert-Equal ([IO.File]::Exists($exe)) $hadExe "$case - original exe presence"
        if ($hadExe) {
            Assert-Equal ([Convert]::ToBase64String([IO.File]::ReadAllBytes($exe))) $before "$case - original exe bytes"
        }
        $remaining = @(if (Test-Path -LiteralPath $InstallDir) { Get-ChildItem -LiteralPath $InstallDir -Force })
        Assert-Equal $remaining.Count ([int]$hadExe) "$case - no leftover files"
        Assert-Equal $key.Values['Path'] $originalPath "$case - original PATH"
        Assert-Equal $key.Kinds['Path'] 'ExpandString' "$case - original PATH kind"
        Assert-Equal $owners.Values.Count (1 + [int]$remove) "$case - original ownership count"
        Assert-Equal $owners.Values[$other] $other "$case - unrelated ownership preserved"
        if ($remove) { Assert-Equal $owners.Values[$InstallDir] $InstallDir "$case - existing ownership preserved" }
    }
    foreach ($fault in @('owner write', 'marker write', 'fresh version', 'upgrade version')) {
        $InstallDir = Join-Path $work $fault
        $null = [IO.Directory]::CreateDirectory($InstallDir)
        $exe = Join-Path $InstallDir 'kaf.exe'
        $hadExe = $fault -ne 'fresh version'
        if ($hadExe) { [IO.File]::WriteAllBytes($exe, $oldBytes) }
        $registry = [RegistryRootFixture]::new()
        $owners = $registry.Owners
        $key = $registry.Environment
        $failure = "simulated $fault failure"
        if ($fault.EndsWith('write')) {
            $owners.MatchSetFaultName = $true
            $owners.SetFaultName = if ($fault -eq 'owner write') { $InstallDir } else { '' }
            $owners.BeforeSet = {
                param($name)
                if ($name -eq '' -and $owners.Values[$InstallDir] -cne $InstallDir) { throw 'The directory owner must already be written.' }
                throw [IO.IOException]::new($failure)
            }.GetNewClosure()
        }
        & {
            if ($fault.EndsWith('version')) {
                function Get-KafVersion {
                    Assert-Equal ([Convert]::ToBase64String([IO.File]::ReadAllBytes($exe))) ([Convert]::ToBase64String($newBytes)) 'version check sees replacement'
                    throw [IO.IOException]::new("simulated $fault failure")
                }
            }
            Assert-Throws { Invoke-KafTransaction $registry $replacement } $failure
        }
        Assert-Equal ($key.SetCalls + $key.DeleteCalls) 0 "$fault - no PATH writes"
        Assert-Equal $owners.ValueCount 0 "$fault - no leaked ownership"
        if ($fault.EndsWith('version')) { Assert-Equal $owners.SetCalls 0 "$fault - before ownership writes" }
        Assert-Equal $owners.DeleteCalls ([int]($fault -eq 'marker write')) "$fault - undo only completed ownership writes"
        Assert-Equal ([IO.File]::Exists($exe)) $hadExe "$fault - original presence restored"
        if ($hadExe) {
            Assert-Equal ([Convert]::ToBase64String([IO.File]::ReadAllBytes($exe))) ([Convert]::ToBase64String($oldBytes)) "$fault - original bytes restored"
        }
        Assert-Equal ([IO.Directory]::GetFileSystemEntries($InstallDir).Length) ([int]$hadExe) "$fault - no leftover files"
        $result = Invoke-KafTransaction $registry $replacement
        Assert-Equal $result.PathChanged $true "$fault - retry updates PATH"
        Assert-Equal $result.Version 'kaf fixture' "$fault - retry reports verified version"
        Assert-Equal $key.Values['Path'] $InstallDir "$fault - retry installs PATH"
        Assert-Equal $owners.Values[''] 'created' "$fault - retry records created PATH"
    }

    # Block rollback after the replacement is visible, not during the initial swap.
    foreach ($upgrade in @($false, $true)) { & {
        $InstallDir = Join-Path $work "blocked rollback $upgrade"
        $null = [IO.Directory]::CreateDirectory($InstallDir)
        $exe = Join-Path $InstallDir 'kaf.exe'
        if ($upgrade) { [IO.File]::WriteAllBytes($exe, $oldBytes) }
        $registry = [RegistryRootFixture]::new()
        $blocker = @{ Handle = $null }
        function Get-KafVersion {
            Assert-Equal ([Convert]::ToBase64String([IO.File]::ReadAllBytes($exe))) ([Convert]::ToBase64String($newBytes)) 'blocked rollback sees replacement'
            Block-FileDeletion $exe $blocker
            throw [IO.IOException]::new('simulated version probe failure')
        }
        try {
            try {
                $null = Invoke-KafTransaction $registry $replacement
                throw 'Expected blocked rollback.'
            } catch {
                $message = $_.Exception.Message
                if (!$message.Contains('simulated version probe failure')) { throw }
            }
            Assert-Equal ([Convert]::ToBase64String([IO.File]::ReadAllBytes($blocker.BytesPath))) ([Convert]::ToBase64String($newBytes)) 'blocked rollback preserves replacement bytes'
            $backup = @([IO.Directory]::GetFiles($InstallDir) | Where-Object { $_ -ne $exe })
            Assert-Equal $backup.Count ([int]$upgrade) 'blocked rollback leaves only the previous executable as backup'
            if ($upgrade) {
                if (!$message.Contains("recover the previous executable from $($backup[0])")) { throw $message }
                Assert-Equal ([Convert]::ToBase64String([IO.File]::ReadAllBytes($backup[0]))) ([Convert]::ToBase64String($oldBytes)) 'blocked rollback preserves backup bytes'
            } elseif (!$message.Contains('could not remove') -or !$message.Contains($exe)) { throw $message }
            Assert-Equal ($registry.Environment.SetCalls + $registry.Environment.DeleteCalls) 0 'blocked rollback never edits PATH'
            Assert-Equal ($registry.Owners.SetCalls + $registry.Owners.DeleteCalls) 0 'blocked rollback never edits ownership'
        } finally {
            if ($blocker.Handle) { $blocker.Handle.Dispose() }
        }
    } }

    if ([Environment]::OSVersion.Platform -eq 'Win32NT') {
        function New-HookedTransaction([string]$beforeCall, [string]$hook) {
            $source = $functions['Invoke-KafTransaction'].Extent.Text
            if ([regex]::Matches($source, [regex]::Escape($beforeCall)).Count -ne 1) {
                throw "Expected exactly one transaction call to $beforeCall."
            }
            # Inject only in a local copy; the native operation still runs once.
            [scriptblock]::Create($source.Replace($beforeCall, ('$({0}; {1})' -f $hook, $beforeCall)))
        }

        function Assert-ExecutableProtected([string]$path) {
            try {
                $writer = [IO.File]::Open($path, 'Open', 'Write', [IO.FileShare]'ReadWrite, Delete')
                $writer.Dispose()
                throw 'Executable guard allowed a concurrent writer.'
            } catch {
                if (($_.Exception.GetBaseException().HResult -band 0xffff) -ne 32) { throw }
            }
            $destination = "$path.moved"
            try {
                [IO.File]::Move($path, $destination)
                throw 'Executable guard allowed a concurrent rename.'
            } catch {
                # Windows can report access denied for a blocked rename.
                if (($_.Exception.GetBaseException().HResult -band 0xffff) -notin @(32, 5)) { throw }
            }
            Assert-Equal ([IO.File]::Exists($path)) $true 'guard keeps original pathname'
            Assert-Equal ([IO.File]::Exists($destination)) $false 'guard prevents rename'
        }

        foreach ($swapCase in @('fresh failure', 'upgrade failure', 'upgrade preflight', 'fresh locked preflight',
            'upgrade rewrite failure', 'upgrade rewrite preflight', 'upgrade missing failure', 'upgrade missing preflight')) { & {
            $upgrade = $swapCase.StartsWith('upgrade')
            $beforeProbe = $swapCase.EndsWith('preflight')
            $locked = $swapCase.Contains('locked')
            $rewrite = $swapCase.Contains('rewrite')
            $missing = $swapCase.Contains('missing')
            $primary = if ($beforeProbe) { 'installation changed before version check' } else { 'simulated version probe failure' }
            $InstallDir = Join-Path $work "outside replacement $swapCase"
            $null = [IO.Directory]::CreateDirectory($InstallDir)
            $exe = Join-Path $InstallDir 'kaf.exe'
            if ($upgrade) { [IO.File]::WriteAllBytes($exe, $oldBytes) }
            $registry = [RegistryRootFixture]::new()
            $outside = Join-Path $work "outside binary $swapCase"
            $displaced = Join-Path $work "displaced binary $swapCase"
            $occupant = @{ Fingerprint = $null; Handle = $null }
            $outsideBytes = [byte[]]$newBytes.Clone()
            if ($rewrite) { $outsideBytes[2] = $outsideBytes[2] -bxor 1 }
            [IO.File]::WriteAllBytes($outside, $outsideBytes)
            function Set-OutsideFile {
                if ($rewrite) {
                    [IO.File]::WriteAllBytes($exe, $outsideBytes)
                    $occupant.Fingerprint = Get-KafFingerprint $exe
                } else {
                    # Keep the displaced file alive to prevent reuse of its ID.
                    [IO.File]::Move($exe, $displaced)
                    if (-not $missing) {
                        $occupant.Fingerprint = Get-KafFingerprint $outside
                        [IO.File]::Move($outside, $exe)
                    }
                }
                if ($locked) { $occupant.Handle = [IO.File]::Open($exe, 'Open', 'Read', 'Read') }
            }
            # Race the two unlocked intervals: before the probe guard opens,
            # and after it closes but before rollback acquires its handle.
            if ($beforeProbe) {
                $guard = (Get-Command Enter-KafGuard).ScriptBlock
                function Enter-KafGuard($path, $fingerprint, $transaction) {
                    Set-OutsideFile
                    & $guard $path $fingerprint $transaction
                }
            } else {
                . (New-HookedTransaction '[Kaf.InstallerV1]::OpenForRollback($exe)' 'Set-OutsideFile')
            }
            function Get-KafVersion {
                if ($beforeProbe) { throw 'Must not launch an outside executable.' }
                Assert-ExecutableProtected $exe
                throw [IO.IOException]::new($primary)
            }
            try {
                try {
                    $null = Invoke-KafTransaction $registry $replacement
                    throw 'Expected a failed version check or a changed executable.'
                } catch {
                    $message = $_.Exception.Message
                    if ($beforeProbe -and $missing) {
                        if ($_.Exception.GetBaseException() -isnot [IO.FileNotFoundException]) { throw }
                    } elseif (!$message.Contains($primary)) { throw }
                    if ($locked) {
                        if (!$message.Contains("could not remove $exe") -or
                            !$message.Contains('inspect the current executable before retrying')) { throw }
                    } elseif (!$missing -and !$message.Contains("$exe changed; left it untouched")) { throw }
                }
                $expectedBytes = if ($missing) { $oldBytes } else { $outsideBytes }
                Assert-Equal ([Convert]::ToBase64String([IO.File]::ReadAllBytes($exe))) ([Convert]::ToBase64String($expectedBytes)) "$swapCase - executable bytes"
                if (!$missing) {
                    Assert-Equal (Get-KafFingerprint $exe) $occupant.Fingerprint "$swapCase - later writer keeps its executable"
                }
                $backups = @([IO.Directory]::GetFiles($InstallDir) | Where-Object { $_ -ne $exe })
                Assert-Equal $backups.Count ([int]($upgrade -and !$missing)) "$swapCase - surviving backups"
                if ($backups.Count) {
                    if (!$message.Contains("recover the previous executable from $($backups[0])")) { throw $message }
                    Assert-Equal ([Convert]::ToBase64String([IO.File]::ReadAllBytes($backups[0]))) ([Convert]::ToBase64String($oldBytes)) "$swapCase - backup bytes intact"
                }
                Assert-Equal ($registry.Environment.SetCalls + $registry.Environment.DeleteCalls) 0 "$swapCase - no PATH writes"
                Assert-Equal ($registry.Owners.SetCalls + $registry.Owners.DeleteCalls) 0 "$swapCase - no ownership writes"
            } finally { if ($occupant.Handle) { $occupant.Handle.Dispose() } }
        } }

        & {
            $InstallDir = Join-Path $work 'probe and PATH guard'
            $exe = Join-Path $InstallDir 'kaf.exe'
            $registry = [RegistryRootFixture]::new()
            $checkGuard = (Get-Command Assert-ExecutableProtected).ScriptBlock
            $checked = @{ Probe = 0; Path = 0 }
            $registry.Environment.BeforeSet = {
                & $checkGuard $exe
                $checked.Path++
            }.GetNewClosure()
            function Get-KafVersion {
                Assert-ExecutableProtected $exe
                $checked.Probe++
                return 'kaf fixture'
            }
            $result = Invoke-KafTransaction $registry $replacement
            Assert-Equal $result.PathChanged $true 'guarded transaction commits PATH'
            Assert-Equal $checked.Probe 1 'guard held during probe'
            Assert-Equal $checked.Path 1 'guard held during PATH write'
            Assert-Equal $registry.Environment.Values['Path'] $InstallDir 'guarded transaction installs expected PATH'
            Assert-Equal ([Convert]::ToBase64String([IO.File]::ReadAllBytes($exe))) ([Convert]::ToBase64String($newBytes)) 'guarded transaction installs expected executable'
        }

        & {
            $InstallDir = Join-Path $work 'deletion handle race'
            $null = [IO.Directory]::CreateDirectory($InstallDir)
            $exe = Join-Path $InstallDir 'kaf.exe'
            $registry = [RegistryRootFixture]::new()
            $race = @{ Called = 0 }
            function Get-KafVersion { throw 'simulated version probe failure' }
            . (New-HookedTransaction '[Kaf.InstallerV1]::MarkForDeletion($file.SafeFileHandle)' '$race.Called++; Assert-ExecutableProtected $exe')
            # Keep checks outside rollback's composed error so a hook assertion
            # cannot be mistaken for the original version error.
            try {
                $null = Invoke-KafTransaction $registry $replacement
                throw 'Expected version probe failure.'
            } catch {
                Assert-Equal $_.Exception.Message 'simulated version probe failure' 'delete-by-handle retains only primary error'
            }
            Assert-Equal $race.Called 1 'rollback invokes disposition once through the verified handle'
            Assert-Equal ([IO.Directory]::GetFileSystemEntries($InstallDir).Length) 0 'delete-by-handle removes only the verified file'
            Assert-Equal ($registry.Environment.SetCalls + $registry.Environment.DeleteCalls) 0 'delete-by-handle never edits PATH'
            Assert-Equal ($registry.Owners.SetCalls + $registry.Owners.DeleteCalls) 0 'delete-by-handle never edits ownership'
        }

        & {
            $InstallDir = Join-Path $work 'non-pipe probe'
            $null = [IO.Directory]::CreateDirectory($InstallDir)
            $exe = Join-Path $InstallDir 'kaf.exe'
            [IO.File]::WriteAllBytes($exe, $oldBytes)
            $registry = [RegistryRootFixture]::new()
            $registry.Environment.SetValue('Path', 'original;;', 'ExpandString')
            $registry.Environment.SetCalls = 0
            $process = [ProbeProcessFixture]::new()
            $process.HasExited = $true # If a regression returns EOF, fail immediately instead of waiting.
            function Get-KafVersion {
                $process.StandardOutput = [IO.StreamReader]::new([IO.File]::OpenRead($replacement))
                Wait-KafProbe $process ([Diagnostics.Stopwatch]::StartNew())
            }
            try {
                $null = Invoke-KafTransaction $registry $replacement
                throw 'Expected PeekNamedPipe to reject a regular file.'
            } catch {
                $cause = $_.Exception
                while ($cause -and $cause -isnot [ComponentModel.Win32Exception]) { $cause = $cause.InnerException }
                if (!$cause -or $cause.NativeErrorCode -in @(0, 109)) { throw }
            }
            Assert-Equal $process.DisposeCalls 1 'non-pipe probe disposed'
            Assert-Equal ([Convert]::ToBase64String([IO.File]::ReadAllBytes($exe))) ([Convert]::ToBase64String($oldBytes)) 'non-pipe probe restores original executable'
            Assert-Equal ([IO.Directory]::GetFileSystemEntries($InstallDir).Length) 1 'non-pipe probe leaves no staging files'
            Assert-Equal $registry.Environment.Values['Path'] 'original;;' 'non-pipe probe preserves PATH'
            Assert-Equal ($registry.Environment.SetCalls + $registry.Environment.DeleteCalls) 0 'non-pipe probe never writes PATH'
            Assert-Equal $registry.Owners.ValueCount 0 'non-pipe probe never claims ownership'
        }
    }

    & {
        $InstallDir = Join-Path $work 'staged fingerprint failure'
        $null = [IO.Directory]::CreateDirectory($InstallDir)
        $exe = Join-Path $InstallDir 'kaf.exe'
        [IO.File]::WriteAllBytes($exe, $oldBytes)
        $registry = [RegistryRootFixture]::new()
        function Get-KafFingerprint($path) {
            if ($path -eq $exe -or ![IO.File]::Exists($path)) { throw 'Expected the staged executable, not the installed file.' }
            throw [IO.IOException]::new('simulated staged fingerprint failure')
        }
        function Set-KafExecutable { throw 'Must not swap after a staged fingerprint failure.' }
        function Get-KafVersion { throw 'Must not probe after a staged fingerprint failure.' }
        Assert-Throws { Invoke-KafTransaction $registry $replacement } 'simulated staged fingerprint failure'
        Assert-Equal ([Convert]::ToBase64String([IO.File]::ReadAllBytes($exe))) ([Convert]::ToBase64String($oldBytes)) 'staged fingerprint failure preserves original'
        Assert-Equal ([IO.Directory]::GetFileSystemEntries($InstallDir).Length) 1 'staged fingerprint failure leaves no staged file'
        Assert-Equal ($registry.Environment.SetCalls + $registry.Environment.DeleteCalls) 0 'staged fingerprint failure never edits PATH'
        Assert-Equal ($registry.Owners.SetCalls + $registry.Owners.DeleteCalls) 0 'staged fingerprint failure never edits ownership'
    }

    # A sole token in an originally absent PATH takes the DeleteValue path, not SetValue.
    foreach ($failureAt in @('owner', 'marker', 'Path', 'ambiguous marker')) {
        $InstallDir = Join-Path $work "delete $failureAt"
        $exe = Join-Path $InstallDir 'kaf.exe'
        $registry = [RegistryRootFixture]::new()
        $key = $registry.Environment
        $owners = $registry.Owners
        Assert-Equal (Invoke-KafTransaction $registry $replacement).PathChanged $true 'install into absent PATH'
        Assert-Equal $owners.Values[''] 'created' 'install marks originally absent PATH'

        $ambiguous = $failureAt -eq 'ambiguous marker'
        if ($ambiguous) { $key.Values['Path'] += ";$InstallDir" }
        $original = $key.Values['Path']
        $failure = "simulated $failureAt deletion failure"
        $nameToFail = switch ($failureAt) { 'owner' { $InstallDir } 'Path' { 'Path' } default { '' } }
        $failingKey = if ($failureAt -eq 'Path') { $key } else { $owners }
        $failingKey.BeforeDelete = {
            param($name)
            if ($name -cne $nameToFail) { return }
            $failingKey.BeforeDelete = $null
            if ([IO.File]::Exists($exe)) { throw 'Expected executable to be moved before registry deletion.' }
            if ($failureAt -eq 'Path' -and $owners.ValueCount -ne 0) { throw 'Expected ownership to be cleared before deleting PATH.' }
            throw [IO.IOException]::new($failure)
        }.GetNewClosure()
        $setCalls = $owners.SetCalls
        Assert-Throws { $WarningPreference = 'Stop'; Invoke-KafTransaction $registry -Remove } $failure
        $undoSets = switch ($failureAt) { 'owner' { 0 } 'Path' { 2 } default { 1 } }
        Assert-Equal ($owners.SetCalls - $setCalls) $undoSets "$failureAt failure: undo only completed ownership deletes"
        Assert-Equal $key.Values['Path'] $original "$failureAt failure: original PATH"
        Assert-Equal $key.Kinds['Path'] 'ExpandString' "$failureAt failure: original PATH kind"
        Assert-Equal $owners.ValueCount 2 "$failureAt failure: original ownership count"
        Assert-Equal $owners.Values[$InstallDir] $InstallDir "$failureAt failure: owned token"
        Assert-Equal $owners.Values[''] 'created' "$failureAt failure: created marker"
        Assert-Equal ([Convert]::ToBase64String([IO.File]::ReadAllBytes($exe))) ([Convert]::ToBase64String($newBytes)) "$failureAt failure: original exe bytes"
        Assert-Equal ([IO.Directory]::GetFileSystemEntries($InstallDir).Length) 1 "$failureAt failure: no leftover files"

        $result = & { $WarningPreference = 'Stop'; Invoke-KafTransaction $registry -Remove }
        Assert-Equal $result.PathChanged (-not $ambiguous) "$failureAt retry: changes PATH only if unique"
        Assert-Equal $result.Version $null "$failureAt retry: uninstall does not check version"
        if ($ambiguous) {
            Assert-Equal $key.Values['Path'] $original "$failureAt retry: duplicate PATH untouched"
        } else {
            Assert-Equal ($key.Values.ContainsKey('Path')) $false "$failureAt retry: PATH absent, not empty"
        }
        Assert-Equal $owners.ValueCount 0 "$failureAt retry: all ownership cleared"
        Assert-Equal ([IO.Directory]::GetFileSystemEntries($InstallDir).Length) 0 "$failureAt retry: no leftover files"
    }
} finally {
    if (Test-Path -LiteralPath $work) { Remove-Item -LiteralPath $work -Recurse -Force }
}

Write-Output 'Installer PATH conflict retry, retry bound, and registry/file rollback passed.'
& (Join-Path $PSScriptRoot 'test-install-cancellation.ps1')
