<# Deploy a tested component to the existing EKS demo. No CI/CD. #>
[CmdletBinding()]
param(
    [Parameter(Mandatory=$true)][ValidateSet('dashboard','api','collector','spark')][string]$Component,
    [string]$Profile = 'trong',
    [string]$Region = 'ap-southeast-1',
    [string]$Cluster = 'wikipulse-demo',
    [switch]$Canary,
    [switch]$BuildOnly,
    [switch]$DryRun
)
$ErrorActionPreference = 'Stop'
$repo = Split-Path -Parent $PSScriptRoot
if ($Component -in @('collector','spark') -and -not $BuildOnly) { throw 'Collector and Spark require -BuildOnly until rollout is verified.' }
if ($BuildOnly -and ($Component -notin @('collector','spark') -or $Canary)) { throw '-BuildOnly supports collector or spark without -Canary.' }
$deployment = if ($Component -eq 'api') {
    if ($Canary) { 'api-local-canary' } else { 'api' }
} elseif ($Canary) { 'dashboard-local-20261201-canary' } else { 'dashboard-private-v1-rootless' }
if ($DryRun) {
    if ($BuildOnly) { Write-Output "Dry run: $Component ($Profile, $Region); test, build and push to ECR. No changes." }
    else { Write-Output "Dry run: $Component -> $Cluster/$deployment ($Profile, $Region); test, build, ECR, rollout and health. No changes." }
    exit 0
}
function Invoke-Native([string]$exe, [string[]]$nativeArgs) {
    & $exe @nativeArgs
    if ($LASTEXITCODE -ne 0) { throw "$exe failed with exit code $LASTEXITCODE" }
}
function Read-Native([string]$exe, [string[]]$nativeArgs) {
    $result = & $exe @nativeArgs
    if ($LASTEXITCODE -ne 0) { throw "$exe failed with exit code $LASTEXITCODE" }
    return ($result | Out-String).Trim()
}
function Resolve-RollbackImage([string]$specImage, [string]$repository, [string]$digest, [string[]]$imageIds) {
    if ($specImage -notmatch ('^' + [regex]::Escape($repository) + ':[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$') -or
        $digest -notmatch '^sha256:[0-9a-f]{64}$' -or $imageIds.Count -eq 0) { throw 'Cannot verify tagged image.' }
    foreach ($imageId in $imageIds) {
        if (-not $imageId -or -not $imageId.EndsWith($digest)) { throw 'Running image digest differs from ECR tag.' }
    }
    return "${repository}@$digest"
}
function Stop-SsmTunnel($process, [int]$localPort, [string]$gatewayId) {
    if (-not $process) { return }
    try {
        $children = @(Get-CimInstance Win32_Process -Filter "ParentProcessId=$($process.Id)" -ErrorAction Stop)
        foreach ($child in $children) {
            if ($child.Name -eq 'session-manager-plugin.exe' -and
                $child.CommandLine -like "*$gatewayId*" -and
                $child.CommandLine -match ('localPortNumber.{0,30}' + $localPort + '(?![0-9])')) {
                Stop-Process -Id $child.ProcessId -Force -ErrorAction SilentlyContinue
            }
        }
    } catch { Write-Warning 'Unable to inspect SSM child process; check the local tunnel if needed.' }
    if (-not $process.HasExited) { Stop-Process -Id $process.Id -Force -ErrorAction SilentlyContinue }
}
function Set-PublicationSelector([string]$expected, [string]$desired, [string]$serviceUid) {
    if (-not $expected -or -not $desired -or -not $serviceUid) { throw 'Invalid publication selector change.' }
    $current = Read-Native 'kubectl' ($common + @('get','service','private-publication-serving','-o','json')) | ConvertFrom-Json
    if ($current.metadata.uid -ne $serviceUid -or $current.spec.selector.app -ne $expected -or
        @($current.spec.selector.PSObject.Properties).Count -ne 1) { throw 'Publication service changed; refusing to overwrite.' }
    $ops = @(
        @{op='test';path='/metadata/uid';value=$serviceUid},
        @{op='test';path='/metadata/resourceVersion';value=$current.metadata.resourceVersion},
        @{op='test';path='/spec/selector/app';value=$expected},
        @{op='replace';path='/spec/selector/app';value=$desired}
    )
    $patchFile = Join-Path $temp 'publication-selector-patch.json'
    [IO.File]::WriteAllText($patchFile, (ConvertTo-Json -InputObject $ops -Compress), [Text.UTF8Encoding]::new($false))
    Invoke-Native 'kubectl' ($common + @('patch','service/private-publication-serving','--type=json',"--patch-file=$patchFile"))
}
if ($BuildOnly) {
    foreach ($tool in @('aws','docker')) { if (-not (Get-Command $tool -ErrorAction SilentlyContinue)) { throw "Missing tool: $tool" } }
    $python = Join-Path $repo '.venv/Scripts/python.exe'
    if (-not (Test-Path -LiteralPath $python)) { throw 'Missing .venv/Scripts/python.exe' }
    $oldProfile = $env:AWS_PROFILE; $oldDockerConfig = $env:DOCKER_CONFIG
    $temp = Join-Path $repo ('artifacts/dev-build-' + [guid]::NewGuid().ToString('N'))
    try {
        New-Item -ItemType Directory -Path $temp -Force | Out-Null
        $env:AWS_PROFILE = $Profile
        $account = Read-Native 'aws' @('sts','get-caller-identity','--profile',$Profile,'--region',$Region,'--query','Account','--output','text')
        if ($account -ne '343781771123') { throw 'Unexpected AWS account; refusing build.' }
        Push-Location $repo
        try {
            if ($Component -eq 'collector') {
                Invoke-Native $python @('-m','pytest','ingestion/collector/tests/test_collector.py','ingestion/collector/tests/test_sse.py','ingestion/collector/tests/test_checkpoint.py','ingestion/collector/tests/test_history_live_observations.py','-q','-p','no:cacheprovider','--tb=short')
            }
            $context = Join-Path $temp 'context'
            $copy = 'import pathlib,shutil,sys; p=pathlib.Path(sys.argv[1]); p.mkdir(); c=sys.argv[2]; ignore=shutil.ignore_patterns("tests","__pycache__","*.pyc","*.egg-info"); shutil.copy("pyproject.toml",p); shutil.copytree("shared",p/"shared",ignore=ignore); shutil.copytree("replay",p/"replay",ignore=ignore) if c=="collector" else shutil.copytree("processing/spark",p/"processing/spark",ignore=ignore); shutil.copytree("ingestion/collector/app",p/"ingestion/collector/app",ignore=ignore) if c=="collector" else shutil.copytree("config",p/"config",ignore=ignore); shutil.copy("ingestion/envelope.py",p/"ingestion/envelope.py") if c=="collector" else None'
            $copyScript = Join-Path $temp 'copy-context.py'
            [IO.File]::WriteAllText($copyScript, $copy, [Text.UTF8Encoding]::new($false))
            Invoke-Native $python @($copyScript,$context,$Component)
        } finally { Pop-Location }
        $registry = "$account.dkr.ecr.$Region.amazonaws.com"
        $tag = "${registry}/wikipulse-demo/${Component}:manual-$([DateTime]::UtcNow.ToString('yyyyMMddHHmmss'))-$([guid]::NewGuid().ToString('N').Substring(0,8))"
        $dockerfile = if ($Component -eq 'collector') { 'replay/Dockerfile' } else { 'processing/spark/Dockerfile' }
        Invoke-Native 'docker' @('build','--platform','linux/amd64','-f',(Join-Path $context $dockerfile),'-t',$tag,$context)
        if ($Component -eq 'collector') {
            Invoke-Native 'docker' @('run','--rm','--entrypoint','python',$tag,'-c','import ingestion.collector.app.main')
        } else {
            Invoke-Native 'docker' @('run','--rm','--entrypoint','python',$tag,'-c','import processing.spark.jobs.streaming_job')
            $testsMount = (Join-Path $repo 'processing/spark/tests') + ':/workspace/processing/spark/tests:ro'
            Invoke-Native 'docker' @('run','--rm','-v',$testsMount,'--entrypoint','python',$tag,'-m','pytest','processing/spark/tests/test_scoring_config.py','processing/spark/tests/test_transformations.py::test_normalization_keeps_contract_and_pseudonymizes_user','-q','-p','no:cacheprovider','--tb=short')
        }
        $env:DOCKER_CONFIG = Join-Path $temp 'docker'; New-Item -ItemType Directory -Path $env:DOCKER_CONFIG | Out-Null
        $ecrPassword = Read-Native 'aws' @('ecr','get-login-password','--profile',$Profile,'--region',$Region)
        $ecrPassword | & docker login --username AWS --password-stdin $registry
        $ecrPassword = $null
        if ($LASTEXITCODE -ne 0) { throw 'ECR login failed.' }
        Invoke-Native 'docker' @('push',$tag)
        $tagName = $tag.Split(':')[-1]
        $digest = Read-Native 'aws' @('ecr','describe-images','--repository-name',"wikipulse-demo/$Component",'--image-ids',"imageTag=$tagName",'--profile',$Profile,'--region',$Region,'--query','imageDetails[0].imageDigest','--output','text')
        if ($digest -notmatch '^sha256:[0-9a-f]{64}$') { throw 'ECR did not return a valid digest.' }
        Write-Output "Image pushed: ${registry}/wikipulse-demo/${Component}@$digest. Existing workloads unchanged."
    } finally {
        $env:AWS_PROFILE = $oldProfile; $env:DOCKER_CONFIG = $oldDockerConfig
        if (Test-Path -LiteralPath $temp) {
            $resolved = (Resolve-Path -LiteralPath $temp).Path; $parent = (Resolve-Path -LiteralPath (Join-Path $repo 'artifacts')).Path
            if ([IO.Path]::GetDirectoryName($resolved) -eq $parent -and [IO.Path]::GetFileName($resolved) -match '^dev-build-[0-9a-f]{32}$') { Remove-Item -LiteralPath $resolved -Recurse -Force }
        }
    }
    exit 0
}
foreach ($tool in @('aws','docker','kubectl','session-manager-plugin')) {
    if (-not (Get-Command $tool -ErrorAction SilentlyContinue)) { throw "Missing tool: $tool" }
}
$python = Join-Path $repo '.venv/Scripts/python.exe'
if (-not (Test-Path -LiteralPath $python)) { throw 'Missing .venv/Scripts/python.exe' }
$oldProfile = $env:AWS_PROFILE
$oldDockerConfig = $env:DOCKER_CONFIG
$temp = Join-Path $repo ('artifacts/dev-eks-' + [guid]::NewGuid().ToString('N'))
$tunnel = $null
$oldImage = $null
$newImage = $null
function Set-DashboardImage([string]$expected, [string]$desired) {
    $containerName = if ($Component -eq 'api') { 'api' } else { 'dashboard' }
    $current = Read-Native 'kubectl' ($common + @('get','deployment',$deployment,'-o','json')) | ConvertFrom-Json
    $containers = @($current.spec.template.spec.containers)
    $index = -1
    for ($i=0; $i -lt $containers.Count; $i++) { if ($containers[$i].name -eq $containerName) { $index = $i; break } }
    if ($index -lt 0 -or $containers[$index].image -ne $expected) { throw 'Deployment changed; refusing to overwrite.' }
    $ops = @(
        @{op='test'; path='/metadata/resourceVersion'; value=$current.metadata.resourceVersion},
        @{op='test'; path="/spec/template/spec/containers/$index/name"; value=$containerName},
        @{op='test'; path="/spec/template/spec/containers/$index/image"; value=$expected},
        @{op='replace'; path="/spec/template/spec/containers/$index/image"; value=$desired}
    )
    $patchFile = Join-Path $temp 'image-patch.json'
    [IO.File]::WriteAllText($patchFile, (ConvertTo-Json -InputObject $ops -Compress), [Text.UTF8Encoding]::new($false))
    Invoke-Native 'kubectl' ($common + @('patch',"deployment/$deployment",'--type=json',"--patch-file=$patchFile"))
}
function Invoke-DashboardRollout([string]$previous, [string]$candidate, [string]$restore = $previous) {
    $updated = $false
    try {
        Set-DashboardImage $previous $candidate
        $updated = $true
        Invoke-Native 'kubectl' ($common + @('rollout','status',"deployment/$deployment",'--timeout=180s','--request-timeout=200s'))
        if ($Component -eq 'api') {
            $check = 'import json,urllib.request; base="http://127.0.0.1:8000"; paths=["/health","/api/v1/activity?wiki=enwiki&limit=1","/api/v1/activity?wiki=viwiki&limit=1"]; data=[json.load(urllib.request.urlopen(base+p,timeout=10)) for p in paths]; assert data[0].get("status")=="ok" and all(isinstance(x.get("data"),list) for x in data[1:]); print("ok")'
            $checkArg = 'exec(bytes([' + (([Text.Encoding]::UTF8.GetBytes($check)) -join ',') + ']))'
            $health = Read-Native 'kubectl' ($common + @('exec',"deployment/$deployment",'-c','api','--','python','-c',$checkArg))
        } else {
            $health = Read-Native 'curl.exe' @('--fail','--silent','--show-error','--max-time','20','https://wikipulse.recruitai.io.vn/_stcore/health')
        }
        if ($health -ne 'ok') { throw 'Component health returned an unexpected response.' }
    } catch {
        $failure = $_
        if ($updated -and $previous -ne $candidate) {
            try {
                Set-DashboardImage $candidate $restore
                Invoke-Native 'kubectl' ($common + @('rollout','status',"deployment/$deployment",'--timeout=180s','--request-timeout=200s'))
                Write-Warning 'Restored the previous image; verify service health.'
            } catch { Write-Warning "Automatic rollback failed or deployment changed; previous image: $restore. Inspect current state." }
        } else {
            Write-Warning "Deployment stopped. Previous image: $previous. Inspect current state if patch response was lost."
        }
        throw $failure
    }
}
try {
    New-Item -ItemType Directory -Path $temp -Force | Out-Null
    $env:AWS_PROFILE = $Profile
    $account = Read-Native 'aws' @('sts','get-caller-identity','--profile',$Profile,'--region',$Region,'--query','Account','--output','text')
    if ($account -ne '343781771123') { throw 'Unexpected AWS account; refusing deployment.' }
    $desc = Read-Native 'aws' @('eks','describe-cluster','--name',$Cluster,'--profile',$Profile,'--region',$Region,'--output','json') | ConvertFrom-Json
    if ($desc.cluster.status -ne 'ACTIVE' -or $desc.cluster.name -ne $Cluster) { throw 'EKS cluster is not active.' }
    $endpoint = [uri]$desc.cluster.endpoint
    $instances = Read-Native 'aws' @('ec2','describe-instances','--profile',$Profile,'--region',$Region,'--filters','Name=tag:Name,Values=wikipulse-demo-gateway','Name=instance-state-name,Values=running','--output','json') | ConvertFrom-Json
    $gateways = @($instances.Reservations | ForEach-Object { $_.Instances } | Where-Object { $_ })
    if ($gateways.Count -ne 1) { throw 'Expected exactly one running gateway.' }
    $kubeconfig = Join-Path $temp 'kubeconfig'
    Invoke-Native 'aws' @('eks','update-kubeconfig','--name',$Cluster,'--profile',$Profile,'--region',$Region,'--kubeconfig',$kubeconfig)
    $listener = [System.Net.Sockets.TcpListener]::new([System.Net.IPAddress]::Loopback,0)
    $listener.Start(); $port = $listener.LocalEndpoint.Port; $listener.Stop()
    $params = "host=$($endpoint.Host),portNumber=443,localPortNumber=$port"
    $tunnel = Start-Process -FilePath 'aws' -ArgumentList @('ssm','start-session','--target',$gateways[0].InstanceId,'--document-name','AWS-StartPortForwardingSessionToRemoteHost','--parameters',$params,'--profile',$Profile,'--region',$Region) -WindowStyle Hidden -PassThru
    $server = "https://127.0.0.1:$port"
    $common = @('--kubeconfig',$kubeconfig,"--server=$server","--tls-server-name=$($endpoint.Host)",'--request-timeout=10s','-n','wikipulse')
    $ready = $false
    for ($i=0; $i -lt 30; $i++) {
        if ($tunnel.HasExited) { throw 'SSM tunnel exited.' }
        try { $tcp = [System.Net.Sockets.TcpClient]::new(); $tcp.Connect('127.0.0.1',$port); $tcp.Close(); $ready=$true; break } catch { Start-Sleep -Seconds 1 }
    }
    if (-not $ready) { throw 'SSM tunnel did not open.' }
    $initial = Read-Native 'kubectl' ($common + @('get','deployment',$deployment,'-o','json')) | ConvertFrom-Json
    if ($Canary) {
        $labels = $initial.spec.template.metadata.labels
        if ($labels.app -ne $deployment -or [int]$initial.spec.replicas -ne 1) {
            throw 'Canary must be isolated with one replica before deployment.'
        }
        $services = Read-Native 'kubectl' ($common + @('get','services','-o','json')) | ConvertFrom-Json
        foreach ($service in $services.items) {
            $selector = $service.spec.selector
            if (-not $selector -or @($selector.PSObject.Properties).Count -eq 0) { continue }
            $matchesSelector = $true
            foreach ($property in $selector.PSObject.Properties) {
                if ($labels.($property.Name) -ne $property.Value) { $matchesSelector = $false; break }
            }
            if ($matchesSelector) { throw "Canary is selected by service $($service.metadata.name)." }
        }
    }
    $containers = @($initial.spec.template.spec.containers)
    $matches = @($containers | Where-Object { $_.name -eq $Component })
    if ($matches.Count -ne 1) { throw 'Expected exactly one target container.' }
    $oldImage = $matches[0].image
    $rollbackImage = $oldImage
    if ($oldImage -notmatch '^.+@sha256:[0-9a-f]{64}$') {
        if ($Component -ne 'api') { throw 'Existing image is not pinned to a digest.' }
        $repository = "$account.dkr.ecr.$Region.amazonaws.com/wikipulse-demo/api"
        if ($oldImage -notmatch ('^' + [regex]::Escape($repository) + ':([A-Za-z0-9_][A-Za-z0-9_.-]{0,127})$')) {
            throw 'Existing API image tag is not in the expected ECR repository.'
        }
        $oldTag = $Matches[1]
        $oldDigest = Read-Native 'aws' @('ecr','describe-images','--repository-name','wikipulse-demo/api','--image-ids',"imageTag=$oldTag",'--profile',$Profile,'--region',$Region,'--query','imageDetails[0].imageDigest','--output','text')
        $labelProperties = @($initial.spec.selector.matchLabels.PSObject.Properties)
        if ($labelProperties.Count -eq 0 -or $initial.spec.selector.matchExpressions) { throw 'Unsupported API selector.' }
        $selector = ($labelProperties | ForEach-Object { "$($_.Name)=$($_.Value)" }) -join ','
        $podResult = Read-Native 'kubectl' ($common + @('get','pods','-l',$selector,'-o','json')) | ConvertFrom-Json
        $pods = @($podResult.items | Where-Object { -not $_.metadata.deletionTimestamp })
        if ($pods.Count -ne [int]$initial.spec.replicas -or $pods.Count -eq 0) { throw 'API pods are not stable.' }
        $imageIds = @()
        foreach ($pod in $pods) {
            $status = @($pod.status.containerStatuses | Where-Object { $_.name -eq 'api' })
            if ($status.Count -ne 1 -or -not $status[0].ready) { throw 'API pod is not ready.' }
            $imageIds += $status[0].imageID
        }
        $rollbackImage = Resolve-RollbackImage $oldImage $repository $oldDigest $imageIds
    }
    Push-Location $repo
    try { Invoke-Native $python @('-m','pytest',"$Component/tests",'-q','-p','no:cacheprovider','--disable-warnings','--tb=short') } finally { Pop-Location }
    $context = Join-Path $temp 'context'
    $copy = 'import pathlib,shutil,sys; p=pathlib.Path(sys.argv[1]); p.mkdir(); component=sys.argv[2]; shutil.copy("pyproject.toml",p); shutil.copytree(component,p/component,ignore=shutil.ignore_patterns("tests","__pycache__","*.pyc")); shutil.copytree("shared",p/"shared",ignore=shutil.ignore_patterns("__pycache__","*.pyc","*.egg-info")); (shutil.copytree("ingestion/collector/app",p/"ingestion/collector/app",ignore=shutil.ignore_patterns("__pycache__","*.pyc")) if component=="api" else None)'
    $copyScript = Join-Path $temp 'copy-context.py'
    [IO.File]::WriteAllText($copyScript, $copy, [Text.UTF8Encoding]::new($false))
    Push-Location $repo
    try { Invoke-Native $python @($copyScript,$context,$Component) } finally { Pop-Location }
    $registry = "$account.dkr.ecr.$Region.amazonaws.com"
    $tag = "${registry}/wikipulse-demo/${Component}:manual-$([DateTime]::UtcNow.ToString('yyyyMMddHHmmss'))-$([guid]::NewGuid().ToString('N').Substring(0,8))"
    Invoke-Native 'docker' @('build','--platform','linux/amd64','-f',(Join-Path $context "$Component/Dockerfile"),'-t',$tag,$context)
    if ($Component -eq 'api') {
        Invoke-Native 'docker' @('run','--rm','--entrypoint','python',$tag,'-c','import api.app.main, api.app.frozen_continuity, ingestion.collector.app.history_pg_monotonic')
    }
    $env:DOCKER_CONFIG = Join-Path $temp 'docker'
    New-Item -ItemType Directory -Path $env:DOCKER_CONFIG | Out-Null
    $ecrPassword = Read-Native 'aws' @('ecr','get-login-password','--profile',$Profile,'--region',$Region)
    $ecrPassword | & docker login --username AWS --password-stdin $registry
    $ecrPassword = $null
    if ($LASTEXITCODE -ne 0) { throw 'ECR login failed.' }
    Invoke-Native 'docker' @('push',$tag)
    $tagName = $tag.Split(':')[-1]
    $digest = Read-Native 'aws' @('ecr','describe-images','--repository-name',"wikipulse-demo/$Component",'--image-ids',"imageTag=$tagName",'--profile',$Profile,'--region',$Region,'--query','imageDetails[0].imageDigest','--output','text')
    if ($digest -notmatch '^sha256:[0-9a-f]{64}$') { throw 'ECR did not return a valid digest.' }
    $newImage = "${registry}/wikipulse-demo/${Component}@$digest"
    Write-Output "Previous image: $oldImage"
    Write-Output "New image: $newImage"
    Invoke-DashboardRollout $oldImage $newImage $rollbackImage
    Write-Output "Deployment complete. To restore: use kubectl set image deployment/$deployment $Component=$rollbackImage in namespace wikipulse, through the same EKS context."
} catch {
    if ($oldImage) { Write-Warning "Previous image: $oldImage." }
    throw
} finally {
    if ($tunnel) { Stop-SsmTunnel $tunnel $port $gateways[0].InstanceId }
    $env:AWS_PROFILE = $oldProfile
    $env:DOCKER_CONFIG = $oldDockerConfig
    if (Test-Path -LiteralPath $temp) {
        $resolved = (Resolve-Path -LiteralPath $temp).Path
        $parent = (Resolve-Path -LiteralPath (Join-Path $repo 'artifacts')).Path
        if ([IO.Path]::GetDirectoryName($resolved) -eq $parent -and [IO.Path]::GetFileName($resolved) -match '^dev-eks-[0-9a-f]{32}$') {
            Remove-Item -LiteralPath $resolved -Recurse -Force
        }
    }
}
