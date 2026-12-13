#!/usr/bin/env python3
"""Smoke-test the xtask Windows archive and installer on a hosted Windows runner."""

import argparse
from contextlib import contextmanager
from functools import partial
import hashlib
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Thread


POWERSHELL = r"""
$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
if (-not [Environment]::Is64BitProcess -or
    $PSVersionTable.PSVersion.Major -ne [int]$env:KAF_TEST_PS_MAJOR) {
    throw ('Unexpected PowerShell version or architecture: {0}' -f $PSVersionTable.PSVersion)
}
Write-Host ('PowerShell {0} ({1})' -f $PSVersionTable.PSVersion, $PSVersionTable.PSEdition)

$download = $env:KAF_TEST_INSTALLER
$installDir = $env:KAF_TEST_INSTALL_DIR
$exe = Join-Path $installDir 'kaf.exe'
$originalPath = [string][Environment]::GetEnvironmentVariable('Path', 'User')
Invoke-WebRequest -UseBasicParsing -ErrorAction Stop -TimeoutSec 30 `
    -Uri ($env:KAF_BASE_URL + '/kaf-installer.ps1') -OutFile $download
if ((Get-FileHash -Algorithm SHA256 -LiteralPath $download).Hash -ine $env:KAF_TEST_INSTALLER_HASH) {
    throw 'Downloaded installer does not match the checkout'
}
& $download -Version $env:KAF_TEST_TAG -InstallDir $installDir
$hash = (Get-FileHash -Algorithm SHA256 -LiteralPath $exe).Hash
if ($hash -ine $env:KAF_TEST_EXE_HASH) { throw 'Installed kaf.exe does not match the built executable' }
$version = (& $exe --version) -join ' '
$expectedVersion = 'kaf ' + $env:KAF_TEST_TAG.Substring(1)
if ($LASTEXITCODE -ne 0 -or $version -cne $expectedVersion) {
    throw ('Expected {0}, got {1}' -f $expectedVersion, $version)
}
Write-Host ('Verified {0}, SHA256 {1}' -f $version, $hash)
foreach ($command in @('topics', 'ui', 'schema', 'mcp')) {
    $help = (& $exe $command --help) -join [Environment]::NewLine
    if ($LASTEXITCODE -ne 0 -or $help -notmatch 'Usage:') { throw ('kaf {0} --help failed: {1}' -f $command, $help) }
    Write-Host ('OK: kaf {0} --help' -f $command)
}
if (([Environment]::GetEnvironmentVariable('Path', 'User') -split ';') -notcontains $installDir) {
    throw 'Installer did not add install directory to user PATH'
}
Write-Host 'OK: install directory added to user PATH'
& $download -Uninstall -InstallDir $installDir
if (Test-Path -LiteralPath $exe) { throw 'Uninstall left kaf.exe behind' }
if ([string][Environment]::GetEnvironmentVariable('Path', 'User') -cne $originalPath) {
    throw 'Uninstall did not restore the original user PATH'
}
Write-Host 'OK: uninstall removed kaf.exe and restored user PATH'
"""


def sha256(path):
    digest = hashlib.sha256()
    with path.open('rb') as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b''):
            digest.update(chunk)
    return digest.hexdigest()


@contextmanager
def preserve_user_path(*, expandable):
    import winreg

    def read_path(key):
        try:
            return winreg.QueryValueEx(key, 'Path')
        except FileNotFoundError:
            return None

    # Keep the raw registry value and type, including unexpanded references.
    # Python can restore it even if the PowerShell subprocess times out.
    with winreg.OpenKey(winreg.HKEY_CURRENT_USER, 'Environment', 0, winreg.KEY_READ | winreg.KEY_SET_VALUE) as key:
        original = read_path(key)
        try:
            if expandable:
                winreg.SetValueEx(key, 'Path', 0, winreg.REG_EXPAND_SZ, r';%USERPROFILE%\bin;;%LOCALAPPDATA%\Tools;')
            before = read_path(key)
            yield
            if read_path(key) != before:
                raise AssertionError('Uninstall changed the raw user PATH or its registry type')
        finally:
            current = read_path(key)
            if current != original:
                if original is None:
                    winreg.DeleteValue(key, 'Path')
                else:
                    value, kind = original
                    winreg.SetValueEx(key, 'Path', 0, kind, value)


@contextmanager
def serve_release(directory):
    paths = {'/' + file.name for file in directory.iterdir()}

    class ReleaseHandler(SimpleHTTPRequestHandler):
        def send_head(self):
            if self.path not in paths:
                self.send_error(404)
                return None
            return super().send_head()

    handler = partial(ReleaseHandler, directory=directory)
    with ThreadingHTTPServer(('127.0.0.1', 0), handler) as server:
        thread = Thread(target=server.serve_forever)
        thread.start()
        try:
            yield f'http://127.0.0.1:{server.server_port}'
        finally:
            server.shutdown()
            thread.join()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('tag')
    parser.add_argument('exe', type=Path, help='built kaf.exe used to create the archive')
    args = parser.parse_args()
    if (sys.platform != 'win32' or os.environ.get('GITHUB_ACTIONS') != 'true'
            or os.environ.get('RUNNER_ENVIRONMENT') != 'github-hosted'):
        parser.error('run this test only on a disposable GitHub-hosted Windows runner')
    if not re.fullmatch(r'v[0-9][0-9A-Za-z.+-]*', args.tag):
        parser.error('expected a version tag such as v1.0.0')

    archive = Path('dist') / f'kaf_{args.tag}_windows_amd64.zip'
    installer = Path('packaging/install.ps1')
    checksums = archive.with_suffix('.zip.sha256')
    env = {name: value for name, value in os.environ.items() if not name.startswith('KAF_')}
    env.update(KAF_TEST_TAG=args.tag, KAF_TEST_INSTALLER_HASH=sha256(installer),
               KAF_TEST_EXE_HASH=sha256(args.exe), NO_PROXY='127.0.0.1')

    with TemporaryDirectory(prefix='kaf archive test ') as temp:
        work = Path(temp)
        release = work / 'release'
        release.mkdir()
        shutil.copyfile(archive, release / archive.name)
        shutil.copyfile(checksums, release / 'SHA256SUMS')
        shutil.copyfile(installer, release / 'kaf-installer.ps1')
        with serve_release(release) as base:
            for shell, major in [('powershell.exe', '5'), ('pwsh.exe', '7')]:
                session_dir = work / shell.removesuffix('.exe')
                session_dir.mkdir()
                print(f'Testing {archive.name} with {shell}', flush=True)
                with preserve_user_path(expandable=major == '7'):
                    subprocess.run(
                        [shell, '-NoProfile', '-NonInteractive', '-ExecutionPolicy', 'Bypass', '-Command', POWERSHELL],
                        cwd=session_dir, check=True, timeout=180, env=dict(
                            env, KAF_BASE_URL=base, KAF_TEST_PS_MAJOR=major,
                            KAF_TEST_INSTALLER=str(session_dir / 'kaf-installer.ps1'),
                            KAF_TEST_INSTALL_DIR=str(session_dir / 'nested path' / 'install dir'),
                            KAF_CONFIG=str(session_dir / 'unused config.yaml'),
                        ),
                    )


if __name__ == '__main__':
    main()
