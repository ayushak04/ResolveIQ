[CmdletBinding(PositionalBinding = $false)]
param(
    [Parameter(Mandatory)]
    [ValidatePattern('\A[a-zA-Z0-9][a-zA-Z0-9_.-]*\z')]
    [string]$Context,

    [Parameter(Mandatory)]
    [ValidatePattern('\A[a-z0-9][a-z0-9_-]*\z')]
    [string]$ProjectName,

    [Parameter(Mandatory)]
    [ValidatePattern('\A[a-zA-Z0-9][a-zA-Z0-9_.:-]{0,127}\z')]
    [string]$ExpectedEngineId
)

$ErrorActionPreference = 'Stop'

function Invoke-DeploymentDocker([string[]]$Arguments) {
    # PowerShell 5.1 lacks ProcessStartInfo.ArgumentList. Quote for the Windows
    # argv parser, including backslashes before quotes and at the end of an argument.
    $quoted = foreach ($argument in $Arguments) {
        '"' + (($argument -replace '(\\*)"', '$1$1\"') -replace '(\\+)$', '$1$1') + '"'
    }
    $start = [Diagnostics.ProcessStartInfo]::new()
    $start.FileName = $plan.DockerExecutable
    $start.Arguments = $quoted -join ' '
    $start.WorkingDirectory = $root
    $start.UseShellExecute = $false
    $start.CreateNoWindow = $true
    $start.RedirectStandardInput = $true
    $start.RedirectStandardOutput = $true
    $start.RedirectStandardError = $true
    $process = [Diagnostics.Process]::Start($start)
    try {
        $stdout = $process.StandardOutput.ReadToEndAsync()
        $stderr = $process.StandardError.ReadToEndAsync()
        $process.StandardInput.Close()
        $process.WaitForExit()
        [pscustomobject]@{
            ExitCode = $process.ExitCode
            Stdout = $stdout.GetAwaiter().GetResult().Trim()
            StderrPresent = -not [string]::IsNullOrWhiteSpace($stderr.GetAwaiter().GetResult())
        }
    } finally {
        $process.Dispose()
    }
}

function Read-DeploymentDocker([string[]]$Arguments) {
    $result = Invoke-DeploymentDocker (@('--context', $Context) + $Arguments)
    if ($result.ExitCode -ne 0) { throw 'Docker metadata lookup failed.' }
    $result.Stdout
}

function Assert-DeploymentEngine {
    $endpoint = Read-DeploymentDocker @('context','inspect',$Context,'--format','{{.Endpoints.docker.Host}}')
    if ($endpoint -cne $plan.Endpoint -or
        (Read-DeploymentDocker @('info','--format','{{.OSType}}|{{.ID}}')) -cne "linux|$ExpectedEngineId") {
        throw 'The local Docker context or Engine identity differs from the expected target.'
    }
}

function Read-DeploymentLines([string[]]$Arguments) {
    (Read-DeploymentDocker $Arguments) -split '\r?\n' | Where-Object { $_ }
}

function Get-DeploymentInventory {
    $label = "label=com.docker.compose.project=$ProjectName"
    $names = $plan.Services.Name
    $volumes = $plan.Services.Volume
    $namedContainers = @(
        foreach ($line in Read-DeploymentLines @('ps','-a','--no-trunc','--format','{{.ID}}|{{.Names}}')) {
            $parts = $line.Split('|')
            if ($parts.Count -ne 2 -or $parts[0] -cnotmatch '\A[a-f0-9]{64}\z') {
                throw 'Unexpected container inventory response.'
            }
            if ($parts[1] -cin $names) { [pscustomobject]@{ Id=$parts[0]; Name=$parts[1] } }
        }
    )
    [pscustomobject]@{
        NamedContainers = $namedContainers
        ProjectContainers = @(Read-DeploymentLines @('ps','-aq','--no-trunc','--filter',$label))
        NamedVolumes = @(Read-DeploymentLines @('volume','ls','-q') | Where-Object { $_ -cin $volumes })
        ProjectVolumes = @(Read-DeploymentLines @('volume','ls','-q','--filter',$label))
        NamedNetworks = @(Read-DeploymentLines @('network','ls','--format','{{.Name}}') | Where-Object { $_ -ceq $plan.Network })
        ProjectNetworks = @(Read-DeploymentLines @('network','ls','--filter',$label,'--format','{{.Name}}'))
    }
}

function Get-ServiceDeploymentState($Service, $Inventory) {
    $state = [pscustomobject]@{
        Service=$Service.Service; ContainerId=$null; Status='absent'; Health='none'
        Verified=$false; Check='ContainerMissingOrAmbiguous'
    }
    $candidate = @($Inventory.NamedContainers | Where-Object Name -ceq $Service.Name)
    if ($candidate.Count -ne 1) { return $state }
    $id = $candidate[0].Id
    $state.ContainerId = $id
    $metadata = (Read-DeploymentDocker @('inspect','--type','container','--format',
        '{{.Image}}|{{.State.Status}}|{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}',$id)).Split('|')
    if ($metadata.Count -ne 3 -or $metadata[1] -cnotin @('created','running','paused','restarting','removing','exited','dead') -or
        $metadata[2] -cnotin @('none','starting','healthy','unhealthy')) {
        throw 'Unexpected container state response.'
    }
    $state.Status = $metadata[1]
    $state.Health = $metadata[2]
    $state.Check = 'ImageOwnershipOrHealth'
    if ($id -cnotin $Inventory.ProjectContainers -or $metadata[0] -cne $imageIds[$Service.Service] -or
        $state.Status -cne 'running' -or $state.Health -cne 'healthy' -or
        $Service.Volume -cnotin $Inventory.ProjectVolumes) { return $state }

    $parsed = ConvertFrom-Json -InputObject (Read-DeploymentDocker @('inspect','--type','container',
        '--format','{{json .Mounts}}',$id))
    $mounts = @(foreach ($mount in $parsed) { if ($null -ne $mount) { $mount } })
    $state.Check = 'MountIdentity'
    $dataMount = @($mounts | Where-Object Destination -ceq $Service.DataTarget)
    if ($dataMount.Count -ne 1 -or $dataMount[0].Type -cne 'volume' -or
        $dataMount[0].Name -cne $Service.Volume -or $dataMount[0].RW -ne $true) { return $state }
    if ($Service.Service -ceq 'postgres') {
        $secretMount = @($mounts | Where-Object Destination -ceq $plan.CredentialTarget)
        if ($mounts.Count -ne 2 -or $secretMount.Count -ne 1 -or
            $secretMount[0].Type -cne 'bind' -or $secretMount[0].RW -ne $false) { return $state }
        $source = $secretMount[0].Source -replace '\\','/'
        if ($source -match '^/(?:run/desktop/mnt/host|host_mnt|mnt)/([a-zA-Z])/(.+)$') {
            $source = $Matches[1] + ':/' + $Matches[2]
        }
        if ($source -notmatch '^[a-zA-Z]:/' -or [IO.Path]::GetFullPath($source) -ine $plan.CredentialSource) {
            return $state
        }
    } elseif ($mounts.Count -ne 1) {
        return $state
    }

    $ports = ConvertFrom-Json -InputObject (Read-DeploymentDocker @('inspect','--type','container','--format',
        '{{json .NetworkSettings.Ports}}',$id))
    $bindings = @($ports.($Service.ContainerPort))
    $networks = ConvertFrom-Json -InputObject (Read-DeploymentDocker @('inspect','--type','container','--format',
        '{{json .NetworkSettings.Networks}}',$id))
    $state.Check = 'PortOrNetwork'
    $state.Verified = @($ports.PSObject.Properties).Count -eq 1 -and $bindings.Count -eq 1 -and
        $bindings[0].HostIp -ceq '127.0.0.1' -and $bindings[0].HostPort -ceq $Service.HostPort -and
        @($networks.PSObject.Properties).Count -eq 1 -and $networks.PSObject.Properties.Name -ceq $plan.Network
    if ($state.Verified) { $state.Check = 'Verified' }
    $state
}

$root = Split-Path -Parent $PSScriptRoot
$global:ResolveIQLocalDeploymentEvidence = $evidence = [pscustomobject]@{
    Context = $Context; Project = $ProjectName; ExpectedEngineId = $ExpectedEngineId
    Phase = 'lock'; Result = 'NotDispatched'; DispatchAttempted = $false
    NativeExitCode = $null; NativeStderrPresent = $null
    FreshResourceConflict = $null; ObservedProjectResources = $null
    Services = @(); ReadinessVerified = $false
}
$mutex = $null
$locked = $false
$manifest = $null
$savedEnvironment = @{}
try {
    $mutex = [Threading.Mutex]::new($false, 'Local\ResolveIQLocalDeployment')
    try {
        $locked = $mutex.WaitOne(0)
    } catch [Threading.AbandonedMutexException] {
        $locked = $true
        throw 'A previous deployment was interrupted.'
    }
    if (-not $locked) { throw 'A local deployment is already in progress.' }

    $evidence.Phase = 'preflight'
    # Explicit arguments select the model. Suppress inherited Compose modes such
    # as COMPOSE_REMOVE_ORPHANS, and use the same environment for every call.
    foreach ($name in @((Get-ChildItem Env:COMPOSE_*).Name) + @('DOCKER_HOST','DOCKER_CONTEXT','DOCKER_DEFAULT_PLATFORM')) {
        if (-not $name) { continue }
        $savedEnvironment[$name] = [Environment]::GetEnvironmentVariable($name, 'Process')
        [Environment]::SetEnvironmentVariable($name, $null, 'Process')
    }
    # A shared read permits the client to parse the same Compose file but blocks
    # ordinary writes and deletion while the wrapper is using it.
    $manifestItem = Get-Item -LiteralPath (Join-Path $root 'docker-compose.yml') -Force
    if ($manifestItem -isnot [IO.FileInfo] -or ($manifestItem.Attributes -band [IO.FileAttributes]::ReparsePoint)) {
        throw 'Expected a regular Compose file.'
    }
    $manifest = [IO.File]::Open($manifestItem.FullName, 'Open', 'Read', 'Read')
    $plan = & (Join-Path $PSScriptRoot 'Test-PostgresCompose.ps1') -Context $Context -ProjectName $ProjectName -FreshDeployment

    $evidence.Phase = 'target validation'
    Assert-DeploymentEngine
    $imageIds = @{}
    foreach ($service in $plan.Services) {
        $id = Read-DeploymentDocker @('image','inspect','--format','{{.Id}}',$service.Image)
        if ($id -cnotmatch '\Asha256:[a-f0-9]{64}\z') { throw 'Required local image identity unavailable.' }
        $imageIds[$service.Service] = $id
    }
    $inventory = Get-DeploymentInventory
    $evidence.FreshResourceConflict = [bool]($inventory.NamedContainers.Count -or $inventory.ProjectContainers.Count -or
        $inventory.NamedVolumes.Count -or $inventory.ProjectVolumes.Count -or
        $inventory.NamedNetworks.Count -or $inventory.ProjectNetworks.Count)
    if ($evidence.FreshResourceConflict) { throw 'Existing resources conflict with fresh deployment.' }
    Assert-DeploymentEngine

    $evidence.Phase = 'dispatch'
    $evidence.Result = 'DispatchUnconfirmed'
    $evidence.DispatchAttempted = $true
    $result = Invoke-DeploymentDocker ($plan.Arguments + @('up','-d','--no-recreate','--no-build',
        '--pull','never','--wait','--wait-timeout','90','postgres','redis'))
    $evidence.NativeExitCode = $result.ExitCode
    $evidence.NativeStderrPresent = $result.StderrPresent
    $evidence.Result = 'Dispatched'

    $evidence.Phase = 'result inspection'
    Assert-DeploymentEngine
    $after = Get-DeploymentInventory
    $evidence.ObservedProjectResources = [pscustomobject]@{
        Containers = $after.ProjectContainers.Count
        Volumes = $after.ProjectVolumes.Count
        Networks = $after.ProjectNetworks.Count
    }
    foreach ($service in $plan.Services) {
        $evidence.Services += Get-ServiceDeploymentState $service $after
    }
    Assert-DeploymentEngine
    $evidence.ReadinessVerified = $after.NamedContainers.Count -eq 2 -and $after.ProjectContainers.Count -eq 2 -and
        $after.NamedVolumes.Count -eq 2 -and $after.ProjectVolumes.Count -eq 2 -and
        $after.NamedNetworks.Count -eq 1 -and $after.ProjectNetworks.Count -eq 1 -and
        $after.ProjectNetworks[0] -ceq $plan.Network -and
        @($evidence.Services | Where-Object Verified -eq $true).Count -eq 2
    if ($result.ExitCode -ne 0 -or -not $evidence.ReadinessVerified) {
        throw 'Docker reported failure or verified readiness was not established.'
    }
    $evidence.Phase = 'complete'
    $evidence.Result = 'Ready'
    $evidence
} catch {
    if ($evidence.DispatchAttempted) {
        throw "STOP: Fresh deployment failed during $($evidence.Phase). Inspect the sanitized session evidence before recovery."
    }
    throw "STOP: Fresh deployment refused during $($evidence.Phase). No mutating Docker command was submitted."
} finally {
    if ($null -ne $manifest) { $manifest.Dispose() }
    foreach ($name in $savedEnvironment.Keys) {
        [Environment]::SetEnvironmentVariable($name, $savedEnvironment[$name], 'Process')
    }
    if ($locked) { $mutex.ReleaseMutex() }
    if ($null -ne $mutex) { $mutex.Dispose() }
}
