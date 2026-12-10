[CmdletBinding(DefaultParameterSetName = 'Validate')]
param(
    [Parameter(Mandatory)]
    [ValidatePattern('^[a-zA-Z0-9][a-zA-Z0-9_.-]*$')]
    [string]$Context,

    [Parameter(Mandatory)]
    [ValidatePattern('^[a-z0-9][a-z0-9_-]*$')]
    [string]$ProjectName,

    [Parameter(ParameterSetName = 'Validate')]
    [string]$VolumeOverride,

    [Parameter(ParameterSetName = 'Validate')]
    [ValidatePattern('^[a-zA-Z0-9][a-zA-Z0-9_.-]*$')]
    [string]$ExistingVolume,

    [Parameter(ParameterSetName = 'Validate')]
    [switch]$PassThru,

    [Parameter(Mandatory, ParameterSetName = 'FreshDeployment')]
    [switch]$FreshDeployment
)

$ErrorActionPreference = 'Stop'

function Assert-PrivateAccess([IO.FileSystemInfo]$Item, [bool]$RequireProtectedAcl) {
    $acl = Get-Acl -LiteralPath $Item.FullName
    $owner = [Security.Principal.WindowsIdentity]::GetCurrent().User
    $sidType = [Security.Principal.SecurityIdentifier]
    $rules = @($acl.GetAccessRules($true, $true, $sidType))
    $allowed = @($owner.Value, 'S-1-5-18')  # Provisioning account and LocalSystem
    if (($RequireProtectedAcl -and -not $acl.AreAccessRulesProtected) -or
        $acl.GetOwner($sidType).Value -ne $owner.Value -or
        @($rules | Where-Object {
            $_.IdentityReference.Value -notin $allowed -or $_.AccessControlType -ne 'Allow'
        }).Count -or $owner.Value -notin $rules.IdentityReference.Value) {
        throw 'Unexpected credential ACL.'
    }
}

function Assert-BootstrapFileFormat([IO.Stream]$Stream) {
    if ($Stream.Length -eq 0) { throw 'Empty credential file.' }
    $buffer = [byte[]]::new(4096)
    $bom = @(239, 187, 191)
    $prefix = 0
    try {
        while (($count = $Stream.Read($buffer, 0, $buffer.Length)) -gt 0) {
            # Match the container guard without decoding or retaining the password.
            for ($i = 0; $prefix -ge 0 -and $i -lt $count; $i++) {
                if ($buffer[$i] -ne $bom[$prefix]) { $prefix = -1; break }
                $prefix++
                if ($prefix -eq $bom.Count) { throw 'Credential has a byte-order mark.' }
            }
            if ([Array]::IndexOf($buffer, [byte]0, 0, $count) -ge 0 -or
                [Array]::IndexOf($buffer, [byte]10, 0, $count) -ge 0 -or
                [Array]::IndexOf($buffer, [byte]13, 0, $count) -ge 0) {
                throw 'Credential contains an unsupported byte.'
            }
        }
    } finally {
        [Array]::Clear($buffer, 0, $buffer.Length)
    }
}

function Read-DockerMetadata([string[]]$Arguments) {
    # Capture progress and errors under Windows PowerShell 5.1 and check the native exit status.
    $ErrorActionPreference = 'Continue'
    $PSNativeCommandUseErrorActionPreference = $false
    $output = @(& $docker @Arguments 2>&1)
    if ($LASTEXITCODE -ne 0) { throw 'Docker metadata command failed.' }
    ($output | Where-Object { $_ -is [string] }) -join "`n"
}

$root = Split-Path -Parent $PSScriptRoot
$directory = Join-Path $root '.secrets'
$credential = Join-Path $directory 'postgres-bootstrap-password'
$target = '/run/secrets/postgres_bootstrap_password'

try {
    if ([IO.DriveInfo]::new([IO.Path]::GetPathRoot($root)).DriveFormat -ne 'NTFS') {
        throw 'Expected a local NTFS drive.'
    }
    # Check top-down so a junction is rejected before visiting anything below it.
    $ancestors = @($directory)
    for ($path = [IO.Directory]::GetParent($directory); $null -ne $path; $path = $path.Parent) {
        $ancestors = @($path.FullName) + $ancestors
    }
    foreach ($path in $ancestors) {
        $item = Get-Item -LiteralPath $path -Force
        if ($item -isnot [IO.DirectoryInfo] -or ($item.Attributes -band [IO.FileAttributes]::ReparsePoint)) {
            throw 'Unsafe credential ancestor.'
        }
    }
    Assert-PrivateAccess $item $true
    $file = Get-Item -LiteralPath $credential -Force
    if ($file -isnot [IO.FileInfo] -or
        ($file.Attributes -band ([IO.FileAttributes]::ReparsePoint -bor [IO.FileAttributes]::Device))) {
        throw 'Expected a regular credential file.'
    }
    Assert-PrivateAccess $file $false
    $handle = [IO.File]::Open($credential, 'Open', 'Read', 'Read')
    try {
        Assert-BootstrapFileFormat $handle
    } finally {
        $handle.Dispose()
    }
} catch {
    throw 'STOP: PostgreSQL bootstrap source failed the file, access, or NTFS policy check.'
}

try {
    $docker = (Get-Command docker.exe -CommandType Application).Source
    $endpoint = Read-DockerMetadata @('--context', $Context, 'context', 'inspect', $Context,
        '--format', '{{.Endpoints.docker.Host}}')
    if ($endpoint -notmatch '^npipe:////\./pipe/[^/]+$') { throw 'Expected a local Docker named pipe.' }

    # An explicit null env file keeps the application dotenv out of Compose.
    $baseArguments = @('--context', $Context, 'compose', '--project-directory', $root,
        '--project-name', $ProjectName, '--env-file', 'NUL', '-f', (Join-Path $root 'docker-compose.yml'))
    $arguments = $baseArguments
    $config = @('config','--no-env-resolution','--format','json')
    $isExisting = [bool]$ExistingVolume
    if ([bool]$VolumeOverride -ne $isExisting) { throw 'Supply both existing volume and override.' }
    if ($isExisting) {
        $override = Get-Item -LiteralPath $VolumeOverride -Force
        if ($override -isnot [IO.FileInfo] -or ($override.Attributes -band [IO.FileAttributes]::ReparsePoint) -or
            $override.Extension -notin @('.yaml','.yml') -or
            $override.FullName.StartsWith($directory + '\', [StringComparison]::OrdinalIgnoreCase)) {
            throw 'Unexpected Compose override.'
        }
        $arguments += @('-f', $override.FullName)
    }
    $model = ConvertFrom-Json -InputObject (Read-DockerMetadata ($arguments + $config))
    $pg = $model.services.postgres
    $redis = $model.services.redis
    $bind = @($pg.volumes | Where-Object target -ceq $target)
    $data = @($pg.volumes | Where-Object target -ceq '/var/lib/postgresql/data')
    $volume = $model.volumes.postgres_data
    $expectedName = if ($isExisting) { $ExistingVolume } else { "${ProjectName}_postgres_data" }
    if ($model.name -cne $ProjectName -or @($model.services.PSObject.Properties).Count -ne 2 -or
        $pg.image -cne 'postgres:16-alpine' -or $pg.container_name -cne 'triage_postgres' -or
        $pg.secrets -or $model.secrets -or $pg.volumes_from -or $pg.env_file -or $pg.build -or
        $pg.environment.POSTGRES_PASSWORD_FILE -cne $target -or
        $pg.environment.POSTGRES_USER -cne 'triage' -or $pg.environment.POSTGRES_DB -cne 'triage' -or
        @($pg.environment.PSObject.Properties).Count -ne 3 -or
        @($pg.entrypoint).Count -ne 4 -or $pg.entrypoint[0] -cne '/bin/sh' -or
        $pg.entrypoint[1] -cne '-ec' -or $pg.entrypoint[3] -cne 'resolveiq-postgres' -or
        @($pg.command).Count -ne 1 -or $pg.command[0] -cne 'postgres' -or
        @($pg.volumes).Count -ne 2 -or $bind.Count -ne 1 -or $data.Count -ne 1 -or
        $bind[0].type -cne 'bind' -or $bind[0].source -ine $credential -or
        $bind[0].read_only -isnot [bool] -or -not $bind[0].read_only -or
        $bind[0].bind.create_host_path -isnot [bool] -or $bind[0].bind.create_host_path -or
        $data[0].type -cne 'volume' -or $data[0].source -cne 'postgres_data' -or $data[0].read_only -or
        $volume.name -cne $expectedName -or [bool]$volume.external -ne $isExisting -or
        @($pg.ports).Count -ne 1 -or $pg.ports[0].host_ip -cne '127.0.0.1' -or
        $pg.ports[0].published -ne '55432' -or $pg.ports[0].target -ne 5432 -or $pg.ports[0].protocol -cne 'tcp' -or
        $redis.secrets -or $redis.volumes_from -or $redis.env_file -or
        @($redis.volumes).Count -ne 1 -or $redis.volumes[0].type -cne 'volume' -or
        $redis.volumes[0].source -cne 'redis_data' -or $redis.volumes[0].target -cne '/data') {
        throw 'Unexpected resolved Compose model.'
    }
    if ($isExisting) {
        $base = ConvertFrom-Json -InputObject (Read-DockerMetadata ($baseArguments + $config))
        $base.volumes.postgres_data = $model.volumes.postgres_data
        if ((ConvertTo-Json -InputObject $base -Depth 50 -Compress) -cne
            (ConvertTo-Json -InputObject $model -Depth 50 -Compress)) {
            throw 'Expected only an external PostgreSQL volume override.'
        }
    }
    if ($FreshDeployment) {
        # A deployment plan permits only the repository's local service model.
        $serviceKeys = @('image','container_name','restart','entrypoint','command','environment',
            'healthcheck','networks','ports','volumes')
        $networkName = "${ProjectName}_default"
        $redisVolume = "${ProjectName}_redis_data"
        if (@($model.PSObject.Properties.Name | Where-Object { $_ -cnotin @('name','services','volumes','networks') }).Count -or
            @($model.volumes.PSObject.Properties).Count -ne 2 -or
            @($model.networks.PSObject.Properties).Count -ne 1 -or $model.networks.default.name -cne $networkName -or
            @($model.networks.default.PSObject.Properties.Name | Where-Object { $_ -cnotin @('name','ipam') }).Count -or
            @($model.networks.default.ipam.PSObject.Properties.Name | Where-Object { $_ }).Count -or
            @($volume.PSObject.Properties).Count -ne 1 -or
            $model.volumes.redis_data.name -cne $redisVolume -or
            @($model.volumes.redis_data.PSObject.Properties).Count -ne 1 -or
            @($pg.PSObject.Properties.Name | Where-Object { $_ -cnotin $serviceKeys }).Count -or
            @($redis.PSObject.Properties.Name | Where-Object { $_ -cnotin $serviceKeys }).Count -or
            $redis.entrypoint -or $redis.environment -or
            @($pg.networks.PSObject.Properties).Count -ne 1 -or $pg.networks.PSObject.Properties.Name -cne 'default' -or
            @($redis.networks.PSObject.Properties).Count -ne 1 -or $redis.networks.PSObject.Properties.Name -cne 'default' -or
            $pg.networks.default -or $redis.networks.default -or
            -not $pg.healthcheck.test -or $pg.healthcheck.disable -or
            -not $redis.healthcheck.test -or $redis.healthcheck.disable -or
            $redis.image -cne 'redis:7-alpine' -or $redis.container_name -cne 'triage_redis' -or
            ($redis.command -join '|') -cne 'redis-server|--appendonly|yes' -or
            @($redis.ports).Count -ne 1 -or $redis.ports[0].host_ip -cne '127.0.0.1' -or
            $redis.ports[0].published -ne '6379' -or $redis.ports[0].target -ne 6379 -or
            $redis.ports[0].protocol -cne 'tcp' -or $redis.volumes[0].read_only) {
            throw 'Unexpected fresh deployment topology.'
        }
        $plan = [pscustomobject]@{
            Arguments = $arguments
            DockerExecutable = $docker
            Endpoint = $endpoint
            Network = $networkName
            CredentialSource = $credential
            CredentialTarget = $target
            Services = @(
                [pscustomobject]@{ Service='postgres'; Name=$pg.container_name; Image=$pg.image
                    Volume=$expectedName; DataTarget=$data[0].target; HostPort='55432'; ContainerPort='5432/tcp' }
                [pscustomobject]@{ Service='redis'; Name=$redis.container_name; Image=$redis.image
                    Volume=$redisVolume; DataTarget=$redis.volumes[0].target; HostPort='6379'; ContainerPort='6379/tcp' }
            )
        }
    }
} catch {
    throw 'STOP: Resolved PostgreSQL Compose policy could not be verified. Docker diagnostics withheld.'
}

Write-Host 'PASS: PostgreSQL bootstrap source and resolved Compose policy verified.'
if ($PassThru) { $arguments }
if ($FreshDeployment) { $plan }
