#!/usr/bin/env python3
"""Smoke-test the xtask Windows archive and installer on a hosted Windows runner."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from functools import partial
import hashlib
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
import os
from pathlib import Path
from queue import Empty, Queue
import re
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Barrier, BrokenBarrierError, Thread


POWERSHELL = r"""
$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
if (-not [Environment]::Is64BitProcess -or
    $PSVersionTable.PSVersion.Major -ne [int]$env:KAF_TEST_PS_MAJOR) {
    throw ('Unexpected PowerShell version or architecture: {0}' -f $PSVersionTable.PSVersion)
}
Write-Host ('PowerShell {0} ({1})' -f $PSVersionTable.PSVersion, $PSVersionTable.PSEdition)

$download = $env:KAF_TEST_INSTALLER
if ($env:KAF_TEST_ACTION -eq 'download') {
    Invoke-WebRequest -UseBasicParsing -TimeoutSec 30 -Uri ($env:KAF_BASE_URL + '/kaf-installer.ps1') -OutFile $download
    if ((Get-FileHash -Algorithm SHA256 -LiteralPath $download).Hash -ine $env:KAF_TEST_INSTALLER_HASH) {
        throw 'Downloaded installer does not match the checkout'
    }
    return
}
if ($env:KAF_TEST_ACTION -eq 'uninstall') {
    & $download -Uninstall -InstallDir $env:KAF_TEST_INSTALL_DIR
    return
}
& $download -Version $env:KAF_TEST_TAG -InstallDir $env:KAF_TEST_INSTALL_DIR
if ($env:KAF_TEST_ACTION -eq 'smoke') {
    $exe = Join-Path $env:KAF_TEST_INSTALL_DIR 'kaf.exe'
    $version = (& $exe --version) -join ' '
    $expectedVersion = 'kaf ' + $env:KAF_TEST_TAG.Substring(1)
    if ($LASTEXITCODE -ne 0 -or $version -cne $expectedVersion) { throw "Expected $expectedVersion, got $version" }
    foreach ($command in @('topics', 'ui', 'schema', 'mcp')) {
        $help = (& $exe $command --help) -join [Environment]::NewLine
        if ($LASTEXITCODE -ne 0 -or $help -notmatch 'Usage:') { throw "kaf $command --help failed: $help" }
        Write-Host "OK: kaf $command --help"
    }
}
"""


def sha256(path):
    digest = hashlib.sha256()
    with path.open('rb') as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b''):
            digest.update(chunk)
    return digest.hexdigest()


@contextmanager
def preserve_user_path():
    import ctypes as c
    from ctypes import wintypes as w
    import winreg

    def read():
        try:
            return winreg.QueryValueEx(key, 'Path')
        except FileNotFoundError:
            return None

    def seed(value):
        if value is not None:
            winreg.SetValueEx(key, 'Path', 0, value[1], value[0])
        elif read() is not None:
            winreg.DeleteValue(key, 'Path')

    with winreg.CreateKeyEx(winreg.HKEY_CURRENT_USER, 'Environment', 0,
                            winreg.KEY_READ | winreg.KEY_SET_VALUE) as key:
        original = read()
        try:
            yield read, seed
        finally:
            seed(original)
            notify = c.WinDLL('user32', use_last_error=True).SendMessageTimeoutW
            notify.argtypes = [w.HWND, w.UINT, w.WPARAM, w.LPCWSTR,
                               w.UINT, w.UINT, c.POINTER(c.c_size_t)]
            notify.restype = w.LPARAM  # LRESULT, signed pointer-sized.
            result = c.c_size_t()
            # SMTO_ABORTIFHUNG; Windows applies this timeout to each window.
            if not notify(0xffff, 0x1a, 0, 'Environment', 2, 500, c.byref(result)):
                raise c.WinError(c.get_last_error())


@contextmanager
def path_notifications():
    import ctypes as c
    from ctypes import wintypes as w

    user32 = c.WinDLL('user32', use_last_error=True)
    kernel32 = c.WinDLL('kernel32', use_last_error=True)
    proc = c.WINFUNCTYPE(w.LPARAM, w.HWND, w.UINT, w.WPARAM, w.LPARAM)

    class WindowClass(c.Structure):
        _fields_ = [('style', w.UINT), ('proc', proc), ('class_extra', c.c_int),
                    ('window_extra', c.c_int), ('instance', w.HINSTANCE), ('icon', w.HICON),
                    ('cursor', w.HANDLE), ('background', w.HBRUSH), ('menu', w.LPCWSTR),
                    ('name', w.LPCWSTR)]

    # Declare pointer-sized arguments and results on 64-bit Windows.
    for dll, name, result, args in [
        (kernel32, 'GetModuleHandleW', w.HMODULE, [w.LPCWSTR]),
        (kernel32, 'GetCurrentThreadId', w.DWORD, []),
        (user32, 'DefWindowProcW', w.LPARAM, [w.HWND, w.UINT, w.WPARAM, w.LPARAM]),
        (user32, 'RegisterClassW', w.ATOM, [c.POINTER(WindowClass)]),
        (user32, 'CreateWindowExW', w.HWND, [w.DWORD, w.LPCWSTR, w.LPCWSTR, w.DWORD,
         c.c_int, c.c_int, c.c_int, c.c_int, w.HWND, w.HMENU, w.HINSTANCE, w.LPVOID]),
        (user32, 'GetMessageW', c.c_int, [c.POINTER(w.MSG), w.HWND, w.UINT, w.UINT]),
        (user32, 'DispatchMessageW', w.LPARAM, [c.POINTER(w.MSG)]),
        (user32, 'DestroyWindow', w.BOOL, [w.HWND]),
        (user32, 'PostThreadMessageW', w.BOOL, [w.DWORD, w.UINT, w.WPARAM, w.LPARAM]),
        (user32, 'UnregisterClassW', w.BOOL, [w.LPCWSTR, w.HINSTANCE]),
    ]:
        function = getattr(dll, name)
        function.restype, function.argtypes = result, args
    ready, messages = Queue(), Queue()

    @proc
    def receive(hwnd, message, wparam, lparam):
        if message == 0x1a and lparam and c.wstring_at(lparam) == 'Environment':
            messages.put(None)
        return user32.DefWindowProcW(hwnd, message, wparam, lparam)

    def listen():
        instance = kernel32.GetModuleHandleW(None)
        name = f'KafPathSmoke-{os.getpid()}'
        window_class = WindowClass(proc=receive, instance=instance, name=name)
        if not user32.RegisterClassW(c.byref(window_class)):
            ready.put(c.WinError(c.get_last_error()))
            return
        try:
            # Invisible top-level windows receive broadcasts; message-only windows do not.
            hwnd = user32.CreateWindowExW(0, name, name, 0, 0, 0, 0, 0,
                                           None, None, instance, None)
            if not hwnd:
                ready.put(c.WinError(c.get_last_error()))
                return
            ready.put(kernel32.GetCurrentThreadId())
            try:
                msg = w.MSG()
                while user32.GetMessageW(c.byref(msg), None, 0, 0) > 0:
                    user32.DispatchMessageW(c.byref(msg))
            finally:
                user32.DestroyWindow(hwnd)
        finally:
            user32.UnregisterClassW(name, instance)

    thread = Thread(target=listen, daemon=True)
    thread.start()
    thread_id = ready.get(timeout=10)
    if isinstance(thread_id, Exception):
        raise thread_id
    try:
        yield messages
    finally:
        if not user32.PostThreadMessageW(thread_id, 0x12, 0, 0):  # WM_QUIT
            raise c.WinError(c.get_last_error())
        thread.join(timeout=10)
        if thread.is_alive():
            raise AssertionError('PATH notification listener did not stop')


@contextmanager
def serve_release(directory):
    paths = {'/' + file.name for file in directory.iterdir()}
    simultaneous = Barrier(2, timeout=30)

    class ReleaseHandler(SimpleHTTPRequestHandler):
        def do_GET(self):
            if self.path.startswith('/parallel/'):
                self.path = self.path.removeprefix('/parallel')
                if self.path in paths and self.path.endswith('.zip'):
                    # Release the two real archive downloads together, close
                    # to extraction and the resulting registry updates.
                    try:
                        simultaneous.wait()
                    except BrokenBarrierError:
                        self.send_error(503, 'Both installers did not request the archive')
                        return
            return super().do_GET()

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


def test_shell(shell, directory, env):
    import winreg

    # Process-only policy on a disposable runner. Do not unblock a downloaded
    # file, relax the user's policy, or skip the installer policy check.
    command = [shell, '-NoProfile', '-NonInteractive', '-ExecutionPolicy', 'RemoteSigned',
               '-Command', POWERSHELL]

    def run(action, install_dir=directory, *, diagnostic=None, parallel=False):
        location = env['KAF_BASE_URL'] + ('/parallel' if parallel else '')
        result = subprocess.run(command, cwd=directory, check=diagnostic is None, timeout=180,
                                env=dict(env, KAF_TEST_ACTION=action, KAF_BASE_URL=location,
                                         KAF_TEST_INSTALL_DIR=str(install_dir)),
                                capture_output=diagnostic is not None, text=True, errors='replace')
        if diagnostic is not None:
            output = result.stdout + result.stderr
            if not result.returncode or diagnostic not in output:
                raise AssertionError(f'Expected {diagnostic!r}, got exit {result.returncode}: {output}')

    def installed_bytes(install_dir):
        if sha256(install_dir / 'kaf.exe') != env['KAF_TEST_EXE_HASH']:
            raise AssertionError(f'{install_dir}: installed kaf.exe differs from the built executable')

    run('download')
    shared = directory / 'existing tools'
    shared.mkdir()
    sentinel = shared / 'other-tool.txt'
    sentinel.write_text('leave me alone', encoding='utf-8')
    plain = (r';C:\Tools;;C:\Tools;', winreg.REG_SZ)
    fixtures = [
        ('expandable', (r';%USERPROFILE%\bin;;%LOCALAPPDATA%\Tools;', winreg.REG_EXPAND_SZ)),
        ('plain', plain),
        ('empty', ('', winreg.REG_SZ)),
        ('missing', None),
        ('shared', (f'{shared};;{shared};', winreg.REG_SZ)),
    ]
    with path_notifications() as messages, preserve_user_path() as (read, seed):
        def same_path(expected, action):
            actual = read()
            if actual != expected:
                raise AssertionError(f'{action}: raw PATH {actual!r}, expected {expected!r}')

        def notified(action, install_dir):
            # Discard earlier notifications before observing this operation.
            while True:
                try:
                    messages.get_nowait()
                except Empty:
                    break
            run(action, install_dir)
            try:
                messages.get(timeout=10)
            except Empty:
                raise AssertionError(f'{action}: no WM_SETTINGCHANGE for Environment') from None

        for label, before in fixtures:
            print(f'PATH fixture: {label}', flush=True)
            seed(before)
            target = shared if label == 'shared' else directory / 'nested path' / label
            expected = before if label == 'shared' else (
                (str(target), winreg.REG_EXPAND_SZ) if before is None
                else (f'{before[0]};{target}', before[1]))
            if label == 'expandable':
                notified('smoke', target)
            else:
                run('install', target)
            installed_bytes(target)
            same_path(expected, f'{label} install')
            run('install', target)
            installed_bytes(target)
            same_path(expected, f'{label} reinstall')
            if label == 'expandable':
                notified('uninstall', target)
            else:
                run('uninstall', target)
            if (target / 'kaf.exe').exists():
                raise AssertionError(f'{label}: uninstall left kaf.exe behind')
            same_path(before, f'{label} uninstall')
        if sentinel.read_text(encoding='utf-8') != 'leave me alone':
            raise AssertionError('Uninstall modified a shared directory’s unrelated file')

        for before, dest, diagnostic in [
            (plain, 'split;entry', 'without semicolons'),
            ((42, winreg.REG_DWORD), 'unsupported', 'unexpected user PATH registry type'),
        ]:
            seed(before)
            run('install', directory / dest, diagnostic=diagnostic)
            same_path(before, dest)
            if (directory / dest / 'kaf.exe').exists():
                raise AssertionError(f'{dest}: rejected installation left an executable')

        seed(plain)
        first, second = (directory / name for name in ('concurrent A', 'concurrent B'))
        with ThreadPoolExecutor(max_workers=2) as pool:
            jobs = [pool.submit(run, 'install', target, parallel=True) for target in (first, second)]
            for job in jobs:
                job.result()
        for target in (first, second):
            installed_bytes(target)
        orders = [(f'{plain[0]};{a};{b}', plain[1]) for a, b in ((first, second), (second, first))]
        if read() not in orders:
            raise AssertionError(f'Concurrent installation lost or duplicated entries: {read()!r}')
        run('uninstall', first)
        same_path((f'{plain[0]};{second}', plain[1]), 'first concurrent uninstall')
        run('uninstall', second)
        same_path(plain, 'second concurrent uninstall')
        if any((target / 'kaf.exe').exists() for target in (first, second)):
            raise AssertionError('Uninstall left a concurrently installed kaf.exe behind')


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
                test_shell(shell, session_dir, dict(
                    env, KAF_BASE_URL=base, KAF_TEST_PS_MAJOR=major,
                    KAF_TEST_INSTALLER=str(session_dir / 'kaf-installer.ps1'),
                    KAF_CONFIG=str(session_dir / 'unused config.yaml'),
                ))


if __name__ == '__main__':
    main()
