#!/usr/bin/env python3
"""Smoke-test the xtask Windows archive and installer on a hosted Windows runner."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import csv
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
try {
    if ($env:KAF_TEST_ACTION -eq 'uninstall') {
        & $download -Uninstall -InstallDir $env:KAF_TEST_INSTALL_DIR 3>&1 | ForEach-Object {
            if ($_ -is [System.Management.Automation.WarningRecord]) {
                [Console]::Error.WriteLine($_.Message)
            } else { $_ }
        }
        return
    }
    & $download -Version $env:KAF_TEST_TAG -InstallDir $env:KAF_TEST_INSTALL_DIR
} catch {
    # Assert the original message, not PowerShell's width-dependent rendering.
    [Console]::Error.WriteLine($_.Exception.Message)
    if ($env:KAF_TEST_ACTION -eq 'blocked-replacement' -and $_.InvocationInfo.Line -match '\[IO\.File\]::Replace\(') {
        for ($cause = $_.Exception; $cause; $cause = $cause.InnerException) {
            [Console]::Error.WriteLine(('HRESULT:{0:X8}' -f $cause.HResult))
        }
    }
    throw
}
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
def path_notifications(read_path):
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
            try:
                messages.put(read_path())
            except OSError as error:
                messages.put(error)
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


@contextmanager
def deny_delete_sharing(path):
    import ctypes as c
    from ctypes import wintypes as w

    kernel32 = c.WinDLL('kernel32', use_last_error=True)
    kernel32.CreateFileW.argtypes = [w.LPCWSTR, w.DWORD, w.DWORD, w.LPVOID,
                                     w.DWORD, w.DWORD, w.HANDLE]
    kernel32.CreateFileW.restype = w.HANDLE
    kernel32.CloseHandle.argtypes = [w.HANDLE]
    # GENERIC_READ, FILE_SHARE_READ | FILE_SHARE_WRITE, OPEN_EXISTING.
    # Omitting FILE_SHARE_DELETE specifically prevents replacement, not reads.
    handle = kernel32.CreateFileW(str(path), 0x80000000, 3, None, 3, 0x80, None)
    if handle == c.c_void_p(-1).value:
        raise c.WinError(c.get_last_error())
    try:
        yield
    finally:
        if not kernel32.CloseHandle(handle):
            raise c.WinError(c.get_last_error())


@contextmanager
def hold_path_mutex():
    import ctypes as c
    from ctypes import wintypes as w

    identity = subprocess.check_output(['whoami.exe', '/user', '/fo', 'csv', '/nh'],
                                       text=True, errors='replace', timeout=10)
    sid = next(csv.reader(identity.strip().splitlines()))[1]
    if not re.fullmatch(r'S-\d+(?:-\d+)+', sid):
        raise AssertionError('Could not determine the runner user SID')
    kernel32 = c.WinDLL('kernel32', use_last_error=True)
    for name, result, args in [
        ('CreateMutexW', w.HANDLE, [w.LPVOID, w.BOOL, w.LPCWSTR]),
        ('WaitForSingleObject', w.DWORD, [w.HANDLE, w.DWORD]),
        ('ReleaseMutex', w.BOOL, [w.HANDLE]),
        ('CloseHandle', w.BOOL, [w.HANDLE]),
    ]:
        function = getattr(kernel32, name)
        function.restype, function.argtypes = result, args
    handle = kernel32.CreateMutexW(None, False, rf'Global\kaf-installer-path-{sid}')
    if not handle:
        raise c.WinError(c.get_last_error())
    try:
        waited = kernel32.WaitForSingleObject(handle, 5000)
        if waited not in (0, 0x80):  # WAIT_OBJECT_0 / WAIT_ABANDONED
            raise AssertionError(f'Could not acquire the installer mutex: {waited:#x}')
        try:
            yield
        finally:
            if not kernel32.ReleaseMutex(handle):
                raise c.WinError(c.get_last_error())
    finally:
        kernel32.CloseHandle(handle)


@contextmanager
def preserve_path_owners(targets):
    import winreg

    names = ['', *(str(target) for target in targets)]
    path = r'Software\Kaf\Installer\Path'

    def snapshot():
        values = {}
        try:
            key = winreg.OpenKey(winreg.HKEY_CURRENT_USER, path)
        except FileNotFoundError:
            return values
        with key:
            for name in names:
                try:
                    values[name] = winreg.QueryValueEx(key, name)
                except FileNotFoundError:
                    pass
        return values

    original = snapshot()

    def unchanged(action, expected=original):
        actual = snapshot()
        if actual != expected:
            raise AssertionError(f'{action}: PATH ownership changed: {actual!r}, expected {expected!r}')

    try:
        yield unchanged, snapshot
    finally:
        actual = snapshot()
        if actual != original:
            with winreg.CreateKeyEx(winreg.HKEY_CURRENT_USER, path, 0, winreg.KEY_SET_VALUE) as key:
                for name in actual.keys() - original.keys():
                    winreg.DeleteValue(key, name)
                for name, (value, kind) in original.items():
                    if actual.get(name) != (value, kind):
                        winreg.SetValueEx(key, name, 0, kind, value)


def test_shell(shell, directory, env):
    import winreg

    # Process-only policy on a disposable runner. Do not unblock a downloaded
    # file, relax the user's policy, or skip the installer policy check.
    command = [shell, '-NoProfile', '-NonInteractive', '-ExecutionPolicy', 'RemoteSigned',
               '-Command', POWERSHELL]

    def run(action, install_dir=directory, *, diagnostic=None, warning=None, parallel=False):
        location = env['KAF_BASE_URL'] + ('/parallel' if parallel else '')
        result = subprocess.run(command, cwd=directory, check=not (diagnostic or warning), timeout=180,
                                env=dict(env, KAF_TEST_ACTION=action, KAF_BASE_URL=location,
                                         KAF_TEST_INSTALL_DIR=str(install_dir)),
                                capture_output=bool(diagnostic or warning), text=True, errors='replace')
        expected = diagnostic or warning
        if expected:
            output = result.stdout + result.stderr
            if bool(result.returncode) != bool(diagnostic) or not any(
                    text in output for text in ((expected,) if isinstance(expected, str) else expected)):
                raise AssertionError(f'Expected {expected!r}, got exit {result.returncode}: {output}')

    def installed_bytes(install_dir):
        if sha256(install_dir / 'kaf.exe') != env['KAF_TEST_EXE_HASH']:
            raise AssertionError(f'{install_dir}: installed kaf.exe differs from the built executable')

    run('download')
    shared = directory / 'existing tools'
    shared.mkdir()
    sentinel = shared / 'other-tool.txt'
    sentinel.write_text('leave me alone', encoding='utf-8')
    plain = (r';C:\Tools;;C:\Tools;', winreg.REG_SZ)
    env['KAF_TEST_PATH_TARGET'] = str(shared)
    alias = r'"%KAF_TEST_PATH_TARGET%\"'
    shared_fixtures = [
        ('shared-single', (str(shared), winreg.REG_SZ), True),
        ('shared-duplicates', (f'{shared};;{shared};', winreg.REG_SZ), True),
        ('shared-expandable', (alias, winreg.REG_EXPAND_SZ), True),
        ('shared-literal', (alias, winreg.REG_SZ), False),
        ('shared-relative', (shared.name, winreg.REG_SZ), False),
    ]
    fixtures = [
        (label, before, directory / 'nested path' / label, False)
        for label, before in [
            ('expandable', (r';%USERPROFILE%\bin;;%LOCALAPPDATA%\Tools;', winreg.REG_EXPAND_SZ)),
            ('plain', plain),
            ('empty', ('', winreg.REG_SZ)),
            ('missing', None),
        ]
    ] + [(label, before, shared, existing) for label, before, existing in shared_fixtures]
    # kaf.exe itself fits under MAX_PATH, but kaf.exe.<guid>.tmp does not.
    padding = 222 - len(str(directory).encode('utf-16-le')) // 2 - 1
    if padding < 1:
        raise AssertionError('Temporary root is too long for the 222-character PATH fixture')
    long_target = directory / ('p' * padding)
    fixtures.append(('long-path', plain, long_target, False))
    first, second, duplicated, blocked = (directory / name for name in (
        'concurrent A', 'concurrent B', 'duplicated after install', 'contended install'))
    bracketed = directory / 'literal [ab]'
    rejected = [
        (plain, 'split;entry', 'without semicolons'),
        ((r'%USERPROFILE%\bin', winreg.REG_EXPAND_SZ), '%USERNAME%', 'without %VARIABLE%'),
        (None, '%USERNAME%', 'without %VARIABLE%'),
        ((42, winreg.REG_DWORD), 'unsupported', 'unexpected user PATH registry type'),
    ]
    targets = {target for _, _, target, _ in fixtures} | {first, second, duplicated, blocked, bracketed}
    targets.update(directory / dest for _, dest, _ in rejected)
    with (preserve_user_path() as (read, seed),
          path_notifications(read) as messages,
          preserve_path_owners(sorted(targets)) as (owners_unchanged, owner_snapshot)):
        def same_path(expected, action):
            actual = read()
            if actual != expected:
                raise AssertionError(f'{action}: raw PATH {actual!r}, expected {expected!r}')

        def notified(action, install_dir, expected):
            # Discard earlier notifications before observing this operation.
            while True:
                try:
                    messages.get_nowait()
                except Empty:
                    break
            run(action, install_dir)
            try:
                observed = messages.get(timeout=10)
            except Empty:
                raise AssertionError(f'{action}: no WM_SETTINGCHANGE for Environment') from None
            if isinstance(observed, Exception):
                raise observed
            if observed != expected:
                raise AssertionError(f'{action}: notification saw raw PATH {observed!r}, expected {expected!r}')

        for label, before, target, existing in fixtures:
            print(f'PATH fixture: {label}', flush=True)
            seed(before)
            # PowerShell resolves the relative argument from the test's cwd;
            # it must not confuse it with the relative token in PATH.
            argument = Path(target.name) if label == 'shared-relative' else target
            expected = before if existing else (
                (str(target), winreg.REG_EXPAND_SZ) if before is None
                else (f'{before[0]};{target}', before[1]))
            if label == 'expandable':
                notified('smoke', target, expected)
            else:
                run('install', argument)
            installed_bytes(target)
            same_path(expected, f'{label} install')
            if label in ('plain', 'long-path'):
                exe = target / 'kaf.exe'
                old = b'distinguishable previous kaf.exe'
                exe.write_bytes(old)
            if label == 'plain':
                owners = owner_snapshot()
                with deny_delete_sharing(exe):
                    run('blocked-replacement', argument, diagnostic=('HRESULT:80070020', 'HRESULT:80070005'))
                    if exe.read_bytes() != old:
                        raise AssertionError('Blocked replacement changed the open executable')
                if exe.read_bytes() != old or list(target.iterdir()) != [exe]:
                    raise AssertionError('Blocked replacement changed the executable or left staged files')
                same_path(expected, 'blocked executable replacement')
                owners_unchanged('blocked executable replacement', owners)
            run('install', argument)
            installed_bytes(target)
            same_path(expected, f'{label} reinstall')
            if label in ('plain', 'long-path') and list(target.iterdir()) != [target / 'kaf.exe']:
                raise AssertionError('Successful replacement left extra files in the install directory')
            if label == 'expandable':
                notified('uninstall', target, before)
            else:
                run('uninstall', argument)
            if (target / 'kaf.exe').exists():
                raise AssertionError(f'{label}: uninstall left kaf.exe behind')
            same_path(before, f'{label} uninstall')
            owners_unchanged(f'{label} uninstall')
            if label in ('plain', 'long-path') and any(target.iterdir()):
                raise AssertionError('Uninstall left files in the dedicated install directory')
            if label == 'missing':
                user_readded = (str(target), winreg.REG_EXPAND_SZ)
                seed(user_readded)
                run('uninstall', target)
                same_path(user_readded, 'uninstall after user re-added the former token')
                owners_unchanged('uninstall after user re-added the former token')
        if sentinel.read_text(encoding='utf-8') != 'leave me alone':
            raise AssertionError('Uninstall modified a shared directory’s unrelated file')

        for before, dest, diagnostic in rejected:
            seed(before)
            run('install', directory / dest, diagnostic=diagnostic)
            same_path(before, dest)
            owners_unchanged(dest)
            if (directory / dest / 'kaf.exe').exists():
                raise AssertionError(f'{dest}: rejected installation left an executable')

        # Install through a relative spelling with a trailing separator,
        # then uninstall through the canonical absolute path, not a glob.
        sibling = bracketed.with_name('literal a')
        sibling.mkdir()
        sibling_exe = sibling / 'kaf.exe'
        sibling_exe.write_bytes(b'other kaf binary')
        seed(plain)
        run('install', bracketed.name + '\\')
        installed_bytes(bracketed)
        same_path((f'{plain[0]};{bracketed}', plain[1]), 'bracketed install')
        run('uninstall', bracketed)
        if (bracketed / 'kaf.exe').exists() or sibling_exe.read_bytes() != b'other kaf binary':
            raise AssertionError('Uninstall did not remove only the literal bracketed executable')
        same_path(plain, 'bracketed uninstall')
        owners_unchanged('bracketed uninstall')

        run('install', r'HKCU:\Environment', diagnostic='choose a filesystem install directory')
        same_path(plain, 'non-filesystem install directory')
        owners_unchanged('non-filesystem install directory')

        # Simulate another PATH editor copying the token that kaf appended.
        seed(plain)
        run('install', duplicated)
        installed_bytes(duplicated)
        single = (f'{plain[0]};{duplicated}', plain[1])
        same_path(single, 'install before user duplication')
        doubled = (f'{single[0]};{duplicated}', single[1])
        seed(doubled)
        run('uninstall', duplicated, warning='Multiple identical user PATH entries')
        same_path(doubled, 'ambiguous removal')
        if (duplicated / 'kaf.exe').exists():
            raise AssertionError('Ambiguous PATH removal left kaf.exe behind')
        owners_unchanged('ambiguous removal')
        seed(single)
        run('uninstall', duplicated)
        same_path(single, 'uninstall after user kept just one token')
        owners_unchanged('uninstall after user kept just one token')

        seed(plain)
        run('install', duplicated)
        same_path(single, 'install before user respelling')
        user_spelling = duplicated.with_name(duplicated.name.upper())
        edited = (f'{plain[0]};{user_spelling}', plain[1])
        seed(edited)
        run('uninstall', duplicated)
        same_path(edited, 'uninstall after user respelled the token')
        owners_unchanged('uninstall after user respelled the token')
        if (duplicated / 'kaf.exe').exists():
            raise AssertionError('Uninstall after user respelling left kaf.exe behind')
        seed(single)
        run('uninstall', duplicated)
        same_path(single, 'uninstall after user restored the original spelling')
        owners_unchanged('uninstall after user restored the original spelling')

        seed(plain)
        # Hold the same OS mutex longer than the installer's bounded wait.
        # A scheduler that happens to serialize the HTTP case cannot hide
        # the removal of real mutual exclusion here.
        with hold_path_mutex():
            run('install', blocked, diagnostic='another kaf installation is in progress')
            same_path(plain, 'contended installation')
            if (blocked / 'kaf.exe').exists():
                raise AssertionError('Contended installation wrote kaf.exe')
            owners_unchanged('contended installation')
        run('install', blocked)
        installed_bytes(blocked)
        same_path((f'{plain[0]};{blocked}', plain[1]), 'install after releasing mutex')
        run('uninstall', blocked)
        same_path(plain, 'uninstall after releasing mutex')
        owners_unchanged('uninstall after releasing mutex')

        seed(plain)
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
        owners_unchanged('second concurrent uninstall')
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
        # Windows TEMP can contain an 8.3 alias (RUNNER~1). Use the same long
        # name as the installer without normalizing any pre-existing PATH token.
        work = Path(temp).resolve(strict=True)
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
