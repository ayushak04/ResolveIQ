"""Offline F08 checks. No Docker or database commands are executed."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

import yaml


ROOT = Path(__file__).resolve().parents[1]
TARGET = "/run/secrets/postgres_bootstrap_password"
COMPOSE = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
POSTGRES = COMPOSE["services"]["postgres"]
WINDOWS_PS = Path(os.environ.get("SystemRoot", r"C:\Windows")) / "System32/WindowsPowerShell/v1.0"
POWERSHELL = shutil.which(str(WINDOWS_PS / "powershell.exe"))
GIT_SHELL = Path(r"C:\Program Files\Git\bin\sh.exe")
SHELL = str(GIT_SHELL) if GIT_SHELL.is_file() else shutil.which("sh")


class ComposePolicyTests(unittest.TestCase):
    def test_exclusive_file_bind_and_image_entrypoint_contract(self):
        self.assertEqual(POSTGRES["environment"]["POSTGRES_PASSWORD_FILE"], TARGET)
        self.assertNotIn("POSTGRES_PASSWORD", POSTGRES["environment"])
        self.assertNotIn("secrets", COMPOSE)
        mounts = POSTGRES["volumes"]
        self.assertEqual(mounts[0], "postgres_data:/var/lib/postgresql/data")
        self.assertEqual(mounts[1], {
            "type": "bind",
            "source": "./.secrets/postgres-bootstrap-password",
            "target": TARGET,
            "read_only": True,
            "bind": {"create_host_path": False},
        })
        self.assertEqual(COMPOSE["services"]["redis"]["volumes"], ["redis_data:/data"])
        self.assertEqual(POSTGRES["command"], ["postgres"])
        self.assertEqual(POSTGRES["entrypoint"][:2], ["/bin/sh", "-ec"])
        self.assertEqual(POSTGRES["entrypoint"][3:], ["resolveiq-postgres"])


@unittest.skipUnless(SHELL, "POSIX shell required for the startup guard test")
class StartupGuardTests(unittest.TestCase):
    def setUp(self):
        self.fixture = tempfile.TemporaryDirectory()
        self.addCleanup(self.fixture.cleanup)
        self.directory = Path(self.fixture.name)
        self.credential = self.directory / "credential"
        raw_guard = POSTGRES["entrypoint"][2]
        self.assertNotRegex(raw_guard, r"(?<!\$)\$(?!\$)")
        self.assertIn('exec /usr/local/bin/docker-entrypoint.sh "$$@"', raw_guard)
        self.guard = raw_guard.replace("$$", "$").replace(TARGET, "./credential")
        self.guard = self.guard.replace(
            "/usr/local/bin/docker-entrypoint.sh", "sh ./delegate.sh"
        )
        (self.directory / "delegate.sh").write_bytes(b"printf '%s\\n' \"$@\"\n")
        self.environment = os.environ.copy()
        self.environment.pop("POSTGRES_PASSWORD", None)
        self.environment["POSTGRES_PASSWORD_FILE"] = "./credential"

    def run_guard(self, prefix=""):
        return subprocess.run(
            [SHELL, "-ec", prefix + self.guard, "resolveiq-postgres",
             "postgres", "-c", "example setting"],
            cwd=self.directory, env=self.environment, capture_output=True, timeout=10
        )

    def assert_rejected(self, prefix=""):
        result = self.run_guard(prefix)
        self.assertEqual(result.returncode, 78)
        self.assertEqual(result.stdout, b"")
        self.assertEqual(result.stderr.splitlines(), [
            b"ResolveIQ: invalid PostgreSQL bootstrap credential file."
        ])

    def test_valid_file_preserves_argument_boundaries(self):
        self.credential.write_bytes("fixture with space # % $ café".encode())
        result = self.run_guard()
        self.assertEqual(result.returncode, 0)
        self.assertEqual(result.stdout.splitlines(), [b"postgres", b"-c", b"example setting"])
        self.assertEqual(result.stderr, b"")

    def test_missing_directory_and_invalid_content(self):
        self.assert_rejected()
        self.credential.mkdir()
        self.assert_rejected()
        self.credential.rmdir()
        for data in (b"", b"fixture\n", b"fixture\r", b"fixture\x00value", b"\xef\xbb\xbffixture"):
            with self.subTest(case=data):
                self.credential.write_bytes(data)
                self.assert_rejected()

    def test_read_failure_and_environment_override_are_sanitized(self):
        self.credential.write_bytes(b"fixture")
        self.assert_rejected("cat() { printf 'synthetic read diagnostic' >&2; return 1; }\n")
        self.environment["POSTGRES_PASSWORD"] = "synthetic override"
        self.assert_rejected()
        self.environment.pop("POSTGRES_PASSWORD")
        self.environment["POSTGRES_PASSWORD_FILE"] = "./other"
        self.assert_rejected()


@unittest.skipUnless(POWERSHELL, "Windows PowerShell and NTFS required for host preflight tests")
class HostPreflightTests(unittest.TestCase):
    def test_real_ntfs_checks_and_stubbed_resolved_compose_model(self):
        output = run_windows_fixture(HOST_FIXTURE)
        self.assertIn("PASS synthetic NTFS preflight matrix", output)

    def test_fresh_wrapper_dispatch_and_refusal(self):
        output = run_windows_fixture(DEPLOYMENT_FIXTURE, include_wrapper=True)
        self.assertIn("PASS synthetic deployment matrix", output)
        self.assertNotIn("PRIVATE_SYNTHETIC_CANARY", output)

    def test_native_runner_retains_exit_status_and_argument_boundaries(self):
        wrapper = (ROOT / "scripts" / "Invoke-ResolveIQLocalDeployment.ps1").read_text(encoding="utf-8")
        native = wrapper[wrapper.index("function Invoke-DeploymentDocker"):wrapper.index("function Read-DeploymentDocker")]
        with tempfile.TemporaryDirectory(prefix="resolveiq native fixture ") as temporary:
            root = Path(temporary)
            (root / "argument probe.py").write_text(
                "import json, sys\n"
                "print(json.dumps(sys.argv[1:]))\n"
                "print('PRIVATE_SYNTHETIC_CANARY', file=sys.stderr)\n"
                "sys.exit(19)\n", encoding="ascii",
            )
            executable = str(Path(sys.executable).resolve()).replace("'", "''")
            fixture = native + "\n$plan = @{DockerExecutable='" + executable + "'}\n" + r"""
$ErrorActionPreference = 'Stop'
$root = $PWD.Path
$expected = @('space and punctuation #', 'ends in backslash \', 'quotes " and \"', '')
$result = Invoke-DeploymentDocker (@('-B',(Join-Path $root 'argument probe.py')) + $expected)
$observed = ConvertFrom-Json -InputObject $result.Stdout
if ($result.ExitCode -ne 19 -or -not $result.StderrPresent -or
    ($observed -join '|') -cne ($expected -join '|')) { throw 'Synthetic native capture mismatch.' }
'PASS native argument and exit probe'
"""
            result = run_windows(fixture, root)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("PASS native argument and exit probe", result.stdout)
        self.assertNotIn("PRIVATE_SYNTHETIC_CANARY", result.stdout + result.stderr)


def replace_fixture_function(source, start_marker, end_marker, replacement):
    start = source.index(start_marker)
    end = source.index(end_marker, start)
    return source[:start] + replacement + source[end:]


def run_windows_fixture(fixture, include_wrapper=False):
    # Only copies under the synthetic fixture substitute the native boundaries.
    # The wrappers never resolve a real Docker executable through this fixture.
    preflight = (ROOT / "scripts" / "Test-PostgresCompose.ps1").read_text(encoding="utf-8")
    preflight = replace_fixture_function(preflight, "function Read-DockerMetadata", "\n$root =", """
function Read-DockerMetadata([string[]]$Arguments) {
    $global:metadataCalls++
    if ($Arguments -contains 'inspect') {
        if ($Context -cne 'synthetic') { return 'tcp://unapproved' }
        return 'npipe:////./pipe/synthetic'
    }
    $model = Get-Content -Raw -LiteralPath (Join-Path $root 'model.json') | ConvertFrom-Json
    $model.services.postgres.volumes[1].source = $credential
    if ($global:fixtureCase -eq 'wrong bind') { $model.services.postgres.volumes[1].source += '.different' }
    if ($global:fixtureCase -eq 'create path') { $model.services.postgres.volumes[1].bind.create_host_path = $true }
    if ($global:fixtureCase -eq 'unsafe redis port') { $model.services.redis.ports[0].host_ip = '0.0.0.0' }
    if ($global:fixtureCase -eq 'unexpected hook') { $model.services.postgres | Add-Member NoteProperty pre_start @() }
    if ($Arguments -contains (Join-Path $root 'override.yaml')) {
        $model.volumes.postgres_data.name = 'known-volume'
        $model.volumes.postgres_data | Add-Member NoteProperty external $true
        if ($global:fixtureCase -eq 'wrong override') { $model.services.redis.image = 'unexpected' }
    }
    ConvertTo-Json -InputObject $model -Depth 15
}
""")
    preflight = preflight.replace(
        "$docker = (Get-Command docker.exe -CommandType Application).Source", "$docker = 'synthetic'"
    )
    model = {
        "name": "rq-fixture",
        "services": {
            "postgres": {
                **POSTGRES, "networks": {"default": None},
                "ports": [{"host_ip": "127.0.0.1", "published": "55432", "target": 5432, "protocol": "tcp"}],
                "volumes": [
                    {"type": "volume", "source": "postgres_data", "target": "/var/lib/postgresql/data"},
                    POSTGRES["volumes"][1],
                ],
            },
            "redis": {
                **COMPOSE["services"]["redis"], "networks": {"default": None}, "entrypoint": None,
                "command": ["redis-server", "--appendonly", "yes"],
                "ports": [{"host_ip": "127.0.0.1", "published": "6379", "target": 6379, "protocol": "tcp"}],
                "volumes": [{"type": "volume", "source": "redis_data", "target": "/data"}],
            },
        },
        "networks": {"default": {"name": "rq-fixture_default", "ipam": {}}},
        "volumes": {
            "postgres_data": {"name": "rq-fixture_postgres_data"},
            "redis_data": {"name": "rq-fixture_redis_data"},
        },
    }
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        (root / "scripts").mkdir()
        (root / "scripts" / "Test-PostgresCompose.ps1").write_text(preflight, encoding="utf-8")
        if include_wrapper:
            name = "Invoke-ResolveIQLocalDeployment.ps1"
            wrapper = replace_fixture_function(
                (ROOT / "scripts" / name).read_text(encoding="utf-8"),
                "function Invoke-DeploymentDocker", "\nfunction Read-DeploymentDocker", DOCKER_STUB,
            )
            wrapper = wrapper.replace(
                r"Local\ResolveIQLocalDeployment", fr"Local\ResolveIQ-F08-Test-{root.name}"
            )
            (root / "scripts" / name).write_text(wrapper, encoding="utf-8")
        (root / "model.json").write_text(json.dumps(model), encoding="ascii")
        (root / "override.yaml").write_text("{}\n", encoding="ascii")
        shutil.copyfile(ROOT / "docker-compose.yml", root / "docker-compose.yml")
        result = run_windows(fixture, root)
    if result.returncode:
        raise AssertionError(result.stdout + result.stderr)
    return result.stdout + result.stderr


def run_windows(code, cwd):
    # A script file avoids the Windows command-line limit without touching the checkout.
    fixture_path = cwd / "fixture.ps1"
    fixture_path.write_text(code, encoding="ascii")
    return subprocess.run(
        [POWERSHELL, "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-File", str(fixture_path)],
        cwd=cwd, capture_output=True, text=True, timeout=60,
        env={**os.environ, "PSModulePath": str(WINDOWS_PS / "Modules")},
    )


NTFS_FIXTURE = r"""
$ErrorActionPreference = 'Stop'
$dir = Join-Path $PWD '.secrets'
$file = Join-Path $dir 'postgres-bootstrap-password'
$owner = [Security.Principal.WindowsIdentity]::GetCurrent().User
$system = [Security.Principal.SecurityIdentifier]::new('S-1-5-18')
$policy = [Security.AccessControl.DirectorySecurity]::new()
$policy.SetOwner($owner)
$policy.SetAccessRuleProtection($true, $false)
foreach ($sid in @($owner, $system)) {
    $policy.AddAccessRule([Security.AccessControl.FileSystemAccessRule]::new(
        $sid,'FullControl','ContainerInherit, ObjectInherit','None','Allow'))
}
[void][IO.Directory]::CreateDirectory($dir,$policy)
"""

HOST_FIXTURE = NTFS_FIXTURE + r"""
function Check([string]$Case, [bool]$Accept, [int]$Calls, [hashtable]$Extra = @{}) {
    $global:fixtureCase = $Case
    $global:metadataCalls = 0
    $ok = $false
    try {
        $argsOut = @(& .\scripts\Test-PostgresCompose.ps1 -Context synthetic -ProjectName rq-fixture -PassThru @Extra)
        $ok = $argsOut -ccontains 'NUL'
    } catch {
        if ($_.Exception.Message -notlike 'STOP:*') { throw }
    }
    if ($ok -ne $Accept -or $global:metadataCalls -ne $Calls) { throw "Unexpected synthetic result: $Case" }
}
Check 'missing' $false 0
[void][IO.Directory]::CreateDirectory($file)
Check 'directory' $false 0
[IO.Directory]::Delete($file)
[IO.File]::WriteAllText($file,'')
Check 'empty' $false 0
[IO.File]::WriteAllBytes($file,[byte[]](239,187,191,120))
Check 'BOM' $false 0
[IO.File]::WriteAllBytes($file,[byte[]](120,13,121))
Check 'CR' $false 0
[IO.File]::WriteAllBytes($file,[byte[]](120,10))
Check 'LF' $false 0
[IO.File]::WriteAllBytes($file,([byte[]]((@(120)*4096)+0+121)))
Check 'NUL after buffer boundary' $false 0
[IO.File]::WriteAllText($file,'synthetic')
$lock = [IO.File]::Open($file,'Open','ReadWrite','None')
try { Check 'unreadable' $false 0 } finally { $lock.Dispose() }
$acl = Get-Acl -LiteralPath $file
$untrusted = [Security.Principal.SecurityIdentifier]::new('S-1-1-0')
$acl.AddAccessRule([Security.AccessControl.FileSystemAccessRule]::new($untrusted,'Read','Allow'))
Set-Acl -LiteralPath $file -AclObject $acl
Check 'extra ACL' $false 0
$acl.PurgeAccessRules($untrusted)
Set-Acl -LiteralPath $file -AclObject $acl
Check 'valid' $true 2
Check 'wrong bind' $false 2
Check 'create path' $false 2
$override = @{VolumeOverride='override.yaml'; ExistingVolume='known-volume'}
Check 'approved existing volume' $true 3 $override
Check 'wrong override' $false 3 $override
[IO.File]::Delete($file)
[IO.Directory]::Delete($dir,$false)
[void][IO.Directory]::CreateDirectory((Join-Path $PWD 'synthetic-target'))
$link = New-Item -ItemType Junction -Path $dir -Target (Join-Path $PWD 'synthetic-target')
try { Check 'junction' $false 0 } finally { [IO.Directory]::Delete($dir,$false) }
'PASS synthetic NTFS preflight matrix'
"""

DOCKER_STUB = r"""
function Invoke-DeploymentDocker([string[]]$Arguments) {
    if ($Arguments[0] -cne '--context' -or $Arguments[1] -cne 'synthetic') {
        throw 'Unexpected fixture context argument.'
    }
    if (Test-Path Env:COMPOSE_REMOVE_ORPHANS) { throw 'Unsafe inherited fixture mode.' }
    $action = $Arguments[2]
    $global:dockerActions += $action
    $pg = 'a' * 64
    $redis = 'b' * 64
    $pgImage = 'sha256:' + ('1' * 64)
    $redisImage = 'sha256:' + ('2' * 64)
    $labelled = $Arguments -contains '--filter'
    $launched = $global:dispatches.Count -gt 0 -and $global:fixtureCase -ne 'native failure'
    $out = ''
    $code = 0
    $stderr = $false
    switch ($action) {
        'context' {
            $out = 'npipe:////./pipe/synthetic'
            if ($global:fixtureCase -eq 'endpoint changed') { $out += '-changed' }
        }
        'info' { $out = 'linux|synthetic-engine' }
        'image' {
            $out = if ($Arguments[-1] -eq 'postgres:16-alpine') { $pgImage } else { $redisImage }
            if ($global:fixtureCase -eq 'missing image') { $code = 4 }
        }
        'ps' {
            if ($launched) {
                $out = if ($labelled) { $pg+[char]10+$redis } else { "$pg|triage_postgres"+[char]10+"$redis|triage_redis" }
            } elseif ($global:fixtureCase -eq 'foreign name' -and -not $labelled) {
                $out = "$pg|triage_postgres"
            } elseif ($global:fixtureCase -eq 'unexpected project container') {
                $out = if ($labelled) { $pg } else { "$pg|orphan" }
            }
        }
        'volume' {
            if ($launched -or ($global:fixtureCase -eq 'foreign volume' -and -not $labelled)) {
                $out = 'rq-fixture_postgres_data'+[char]10+'rq-fixture_redis_data'
            }
        }
        'network' {
            if ($launched -or ($global:fixtureCase -eq 'foreign network' -and -not $labelled)) {
                $out = 'rq-fixture_default'
            }
        }
        'compose' {
            $global:dispatches += ,$Arguments
            if ($global:fixtureCase -eq 'interrupted') {
                throw [OperationCanceledException]::new('PRIVATE_SYNTHETIC_CANARY')
            }
            if ($global:fixtureCase -eq 'native failure') {
                $code = 19
                $out = 'PRIVATE_SYNTHETIC_CANARY'
                $stderr = $true
            }
            if ($global:fixtureCase -eq 'valid') {
                $probe = $null
                try { $probe = [IO.File]::Open((Join-Path $root 'docker-compose.yml'),'Open','Write','ReadWrite') }
                catch [IO.IOException] { $global:manifestLocked = $true }
                finally { if ($null -ne $probe) { $probe.Dispose() } }
            }
        }
        'inspect' {
            $isPostgres = $Arguments[-1] -ceq $pg
            $service = if ($isPostgres) { 'postgres' } else { 'redis' }
            switch -Wildcard ($Arguments[-2]) {
                '{{.Image}}*' {
                    $image = if ($isPostgres) { $pgImage } else { $redisImage }
                    if ($global:fixtureCase -eq 'image drift') { $image = 'sha256:' + ('f' * 64) }
                    $health = if ($global:fixtureCase -eq 'unhealthy') { 'unhealthy' } else { 'healthy' }
                    $out = "$image|running|$health"
                }
                '{{json .Mounts}}' {
                    $target = if ($isPostgres) { '/var/lib/postgresql/data' } else { '/data' }
                    $mounts = @(@{Type='volume'; Name="rq-fixture_$($service)_data"; Destination=$target; RW=$true})
                    if ($isPostgres) {
                        $source = Join-Path $root '.secrets\postgres-bootstrap-password'
                        if ($global:fixtureCase -eq 'mount drift') { $source += '.other' }
                        $mounts += @{Type='bind'; Source=$source; Destination='/run/secrets/postgres_bootstrap_password'; RW=$false}
                    }
                    $out = ConvertTo-Json -InputObject $mounts -Compress
                }
                '{{json .NetworkSettings.Ports}}' {
                    $hostIp = if ($global:fixtureCase -eq 'binding drift') { '0.0.0.0' } else { '127.0.0.1' }
                    $hostPort = if ($isPostgres) { '55432' } else { '6379' }
                    $port = if ($isPostgres) { '5432/tcp' } else { '6379/tcp' }
                    $out = ConvertTo-Json -InputObject @{$port=@(@{HostIp=$hostIp; HostPort=$hostPort})} -Compress
                }
                '{{json .NetworkSettings.Networks}}' { $out = '{"rq-fixture_default":{}}' }
                default { throw 'Unexpected fixture inspect field.' }
            }
        }
        default { throw 'Unexpected fixture command.' }
    }
    [pscustomobject]@{ExitCode=$code; Stdout=$out; StderrPresent=$stderr}
}
"""

DEPLOYMENT_FIXTURE = NTFS_FIXTURE + r"""
function Check-Dispatch([string]$Case, [int]$Count, [string]$Phase, [hashtable]$Options=@{}, [string[]]$Extra=@()) {
    $global:fixtureCase = $Case
    $global:metadataCalls = 0
    $global:dockerActions = @()
    $global:dispatches = @()
    $global:manifestLocked = $false
    $global:ResolveIQLocalDeploymentEvidence = $null
    $params = @{Context='synthetic'; ProjectName='rq-fixture'; ExpectedEngineId='synthetic-engine'}
    foreach ($name in $Options.Keys) { $params[$name] = $Options[$name] }
    $env:COMPOSE_REMOVE_ORPHANS = 'true'
    $env:DOCKER_DEFAULT_PLATFORM = 'synthetic/platform'
    $out = $null
    $failure = $null
    try { $out = & .\scripts\Invoke-ResolveIQLocalDeployment.ps1 @params @Extra }
    catch { $failure = $_.Exception.Message }
    if ($global:dispatches.Count -ne $Count -or $env:COMPOSE_REMOVE_ORPHANS -cne 'true' -or
        $env:DOCKER_DEFAULT_PLATFORM -cne 'synthetic/platform' -or $failure -match 'PRIVATE_SYNTHETIC_CANARY') {
        throw "Unsafe dispatch or evidence for synthetic case: $Case"
    }
    $evidence = $global:ResolveIQLocalDeploymentEvidence
    if ($Phase -ceq 'binding') {
        if ($null -ne $evidence -or -not $failure -or $global:metadataCalls -or $global:dockerActions.Count) {
            throw "Unexpected parameter accepted: $Case"
        }
        return
    }
    if ($evidence.Phase -cne $Phase -or $evidence.DispatchAttempted -ne ($Count -eq 1) -or
        (($Phase -ceq 'complete') -ne [bool]$out) -or (($Phase -cne 'complete') -ne [bool]$failure)) {
        throw "Wrong result or phase for synthetic case $Case. $failure Evidence: $($evidence | ConvertTo-Json -Depth 5 -Compress)"
    }
    if ($Count -eq 0 -and ($evidence.Result -cne 'NotDispatched' -or
        $failure -notmatch 'No mutating Docker command was submitted')) {
        throw "Wrong stop diagnostic for synthetic case: $Case"
    }
    if ($Count -eq 1) {
        $expected = @('--context','synthetic','compose','--project-directory',$PWD.Path,'--project-name',
            'rq-fixture','--env-file','NUL','-f',(Join-Path $PWD 'docker-compose.yml'),'up','-d',
            '--no-recreate','--no-build','--pull','never','--wait','--wait-timeout','90','postgres','redis')
        if (($global:dispatches[0] -join '|') -cne ($expected -join '|') -or
            ($evidence | ConvertTo-Json -Depth 5) -match 'PRIVATE_SYNTHETIC_CANARY') {
            throw "Unvalidated arguments or unredacted evidence for synthetic case: $Case"
        }
    }
    switch ($Case) {
        'valid' {
            if (-not $global:manifestLocked -or -not $evidence.ReadinessVerified -or $evidence.Result -cne 'Ready') {
                throw 'Manifest sharing or successful readiness verification failed.'
            }
        }
        'native failure' {
            if ($evidence.NativeExitCode -ne 19 -or -not $evidence.NativeStderrPresent -or $evidence.ReadinessVerified) {
                throw 'Native failure evidence unavailable.'
            }
        }
        'interrupted' {
            if ($evidence.Result -cne 'DispatchUnconfirmed' -or $null -ne $evidence.NativeExitCode -or
                $evidence.ReadinessVerified) { throw 'Interruption evidence unavailable.' }
        }
    }
}

Check-Dispatch 'missing' 0 'preflight'
[void][IO.Directory]::CreateDirectory($file)
Check-Dispatch 'directory' 0 'preflight'
[IO.Directory]::Delete($file)
foreach ($bytes in @('', '239,187,191,120', '120,0,121', '120,13,121', '120,10')) {
    $data = if ($bytes) { [byte[]]($bytes.Split(',')) } else { [byte[]]@() }
    [IO.File]::WriteAllBytes($file,[byte[]]@($data))
    Check-Dispatch 'invalid bytes' 0 'preflight'
}
[IO.File]::WriteAllText($file,'PRIVATE_SYNTHETIC_CANARY')
$lock = [IO.File]::Open($file,'Open','ReadWrite','None')
try { Check-Dispatch 'unreadable' 0 'preflight' } finally { $lock.Dispose() }
$acl = Get-Acl -LiteralPath $file
$untrusted = [Security.Principal.SecurityIdentifier]::new('S-1-1-0')
$acl.AddAccessRule([Security.AccessControl.FileSystemAccessRule]::new($untrusted,'Read','Allow'))
Set-Acl -LiteralPath $file -AclObject $acl
Check-Dispatch 'extra ACL' 0 'preflight'
$acl.PurgeAccessRules($untrusted)
Set-Acl -LiteralPath $file -AclObject $acl

Check-Dispatch 'remote context' 0 'preflight' @{Context='remote'}
Check-Dispatch 'wrong project' 0 'preflight' @{ProjectName='wrong-project'}
Check-Dispatch 'wrong bind' 0 'preflight'
Check-Dispatch 'create path' 0 'preflight'
Check-Dispatch 'unsafe redis port' 0 'preflight'
Check-Dispatch 'unexpected hook' 0 'preflight'
Check-Dispatch 'endpoint changed' 0 'target validation'
Check-Dispatch 'wrong engine' 0 'target validation' @{ExpectedEngineId='wrong-engine'}
Check-Dispatch 'missing image' 0 'target validation'
foreach ($conflict in @('foreign name','unexpected project container','foreign volume','foreign network')) {
    Check-Dispatch $conflict 0 'target validation'
    if (-not $global:ResolveIQLocalDeploymentEvidence.FreshResourceConflict) { throw 'Collision was not recorded.' }
}
Check-Dispatch 'unsafe option' 0 'binding' @{VolumeOverride='override.yaml'}
Check-Dispatch 'extra positional value' 0 'binding' @{} @('unexpected')
Check-Dispatch 'valid' 1 'complete'
foreach ($case in @('native failure','unhealthy','image drift','mount drift','binding drift')) {
    Check-Dispatch $case 1 'result inspection'
}
Check-Dispatch 'interrupted' 1 'dispatch'

[IO.File]::Delete($file)
[IO.Directory]::Delete($dir,$false)
[void][IO.Directory]::CreateDirectory((Join-Path $PWD 'synthetic-target'))
$link = New-Item -ItemType Junction -Path $dir -Target (Join-Path $PWD 'synthetic-target')
try { Check-Dispatch 'junction' 0 'preflight' } finally { [IO.Directory]::Delete($dir,$false) }
'PASS synthetic deployment matrix'
"""
