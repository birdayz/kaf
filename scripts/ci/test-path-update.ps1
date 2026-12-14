#Requires -Version 5.1
# Exercise the installer PATH logic without running the installer or accessing HKCU.
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

$installer = Join-Path (Join-Path $PSScriptRoot '../..') 'packaging/install.ps1'
$tokens = $errors = $null
$ast = [System.Management.Automation.Language.Parser]::ParseFile($installer, [ref]$tokens, [ref]$errors)
if ($errors.Count) { throw ($errors | Out-String) }
foreach ($name in @('Fail', 'Read-UserPath', 'Test-InstallPathEntry', 'Update-UserPath',
    'New-KafSibling', 'Set-KafExecutable', 'Restore-KafExecutable', 'Invoke-KafTransaction')) {
    $definitions = @($ast.EndBlock.Statements | Where-Object {
        $_ -is [System.Management.Automation.Language.FunctionDefinitionAst] -and $_.Name -ceq $name
    })
    if ($definitions.Count -ne 1) { throw "Expected one installer function named $name." }
    $source = $definitions[0].Extent.Text
    if ($source -match 'Microsoft\.Win32\.Registry') { throw "Installer function $name accesses the registry directly." }
    . ([scriptblock]::Create($source))
}

class RegistryKeyFixture {
    [hashtable]$Values = @{}
    [hashtable]$Kinds = @{}
    [int]$PathReads
    [int]$SetCalls
    [int]$ConflictingReads
    [int]$DeleteCalls
    [int]$ValueCount
    [scriptblock]$BeforeSet
    [scriptblock]$BeforeDelete

    [object]GetValue([string]$name) { return $this.Values[$name] }
    [string[]]GetValueNames() { return @($this.Values.Keys) }
    [string]GetValueKind([string]$name) { return $this.Kinds[$name] }
    [object]GetValue([string]$name, [object]$fallback, [string]$options) {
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
        if ($this.BeforeSet) {
            $callback = $this.BeforeSet
            $this.BeforeSet = $null # Inject a single failure, not a failure of the rollback too.
            & $callback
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
    if ($actual -cne $expected) { throw ("{0}: expected '{1}', got '{2}'." -f $what, $expected, $actual) }
}

function Assert-Throws([scriptblock]$action, [string]$message) {
    try { $null = & $action } catch {
        if ($_.Exception.Message.Contains($message)) { return }
        throw
    }
    throw "Expected error: $message"
}

$InstallDir = 'C:\kaf test'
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
    Assert-Equal (Update-UserPath $key $owners -Remove) (-not $ambiguous) 'remove with unrelated unnamed value'
    $expected = if ($ambiguous) { $original } else { '' }
    Assert-Equal $key.Values['Path'] $expected 'only an unambiguous entry is removed'
    Assert-Equal $key.Kinds['Path'] 'ExpandString' 'unowned PATH value stays present with its kind'
    Assert-Equal $owners.ValueCount 1 'only the unrelated unnamed value remains'
    Assert-Equal $owners.Kinds[''] 'Binary' 'unnamed value kind preserved'
    Assert-Equal ([Convert]::ToBase64String($owners.Values[''])) ([Convert]::ToBase64String($defaultBytes)) 'unnamed value bytes preserved'
}

$work = Join-Path ([IO.Path]::GetTempPath()) ('kaf-path-test-' + [guid]::NewGuid().ToString('N'))
try {
    $null = [IO.Directory]::CreateDirectory($work)
    $replacement = Join-Path $work 'source.exe'
    $oldBytes = [byte[]](0x4d, 0x5a, 0, 255, 10)
    $newBytes = [byte[]](0x4d, 0x5a, 0, 254, 13)
    [IO.File]::WriteAllBytes($replacement, $newBytes)
    # Reproduce Windows error 1177: ReplaceFile moved the old executable to
    # the backup but failed before putting the staged replacement in place.
    & {
        function Set-KafExecutable($staged, $backup) {
            [IO.File]::Move($exe, $backup)
            throw [IO.IOException]::new('partial replacement')
        }
        $InstallDir = Join-Path $work 'partial'
        $null = [IO.Directory]::CreateDirectory($InstallDir)
        $exe = Join-Path $InstallDir 'kaf.exe'
        [IO.File]::WriteAllBytes($exe, $oldBytes)
        $registry = [RegistryRootFixture]::new()
        Assert-Throws { Invoke-KafTransaction $registry $replacement } 'partial replacement'
        Assert-Equal ([Convert]::ToBase64String([IO.File]::ReadAllBytes($exe))) ([Convert]::ToBase64String($oldBytes)) 'partial replacement: original restored'
        Assert-Equal ([IO.Directory]::GetFileSystemEntries($InstallDir).Length) 1 'partial replacement: no leftover files'
        Assert-Equal $registry.Environment.SetCalls 0 'partial replacement: PATH untouched'
        Assert-Equal $registry.Owners.SetCalls 0 'partial replacement: ownership untouched'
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
    # A sole token in an originally absent PATH takes the DeleteValue path, not SetValue.
    foreach ($failureAt in @('owner', 'marker', 'Path', 'ambiguous marker')) {
        $InstallDir = Join-Path $work "delete $failureAt"
        $exe = Join-Path $InstallDir 'kaf.exe'
        $registry = [RegistryRootFixture]::new()
        $key = $registry.Environment
        $owners = $registry.Owners
        Assert-Equal (Invoke-KafTransaction $registry $replacement) $true 'install into absent PATH'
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
        Assert-Throws { Invoke-KafTransaction $registry -Remove } $failure
        Assert-Equal $key.Values['Path'] $original "$failureAt failure: original PATH"
        Assert-Equal $key.Kinds['Path'] 'ExpandString' "$failureAt failure: original PATH kind"
        Assert-Equal $owners.ValueCount 2 "$failureAt failure: original ownership count"
        Assert-Equal $owners.Values[$InstallDir] $InstallDir "$failureAt failure: owned token"
        Assert-Equal $owners.Values[''] 'created' "$failureAt failure: created marker"
        Assert-Equal ([Convert]::ToBase64String([IO.File]::ReadAllBytes($exe))) ([Convert]::ToBase64String($newBytes)) "$failureAt failure: original exe bytes"
        Assert-Equal ([IO.Directory]::GetFileSystemEntries($InstallDir).Length) 1 "$failureAt failure: no leftover files"

        Assert-Equal (Invoke-KafTransaction $registry -Remove) (-not $ambiguous) "$failureAt retry: changes PATH only if unique"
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
