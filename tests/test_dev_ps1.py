"""Safe entry-point behavior for the manual EKS deployment tool."""

import base64
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "dev.ps1"


def invoke(*args):
    return subprocess.run(
        ["powershell", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass",
         "-File", str(SCRIPT), *args],
        cwd=ROOT, capture_output=True, text=True, timeout=30,
    )


def test_plan_requires_an_explicit_component():
    result = invoke("-DryRun")
    assert result.returncode != 0


def test_plan_rejects_unsupported_component():
    result = invoke("-Component", "spark", "-DryRun")
    assert result.returncode != 0


def test_dashboard_dry_run_describes_deployment_without_executing():
    result = invoke("-Component", "dashboard", "-DryRun")
    assert result.returncode == 0
    assert "wikipulse-demo" in result.stdout
    assert "dashboard-private-v1-rootless" in result.stdout
    assert "Dry run" in result.stdout


def test_api_dry_run_targets_live_api_without_enabling_continuity():
    result = invoke("-Component", "api", "-DryRun")
    assert result.returncode == 0
    assert "wikipulse-demo" in result.stdout
    assert "api" in result.stdout
    assert "continuity" not in result.stdout.lower()


def test_collector_and_spark_can_be_built_without_rollout():
    for component in ("collector", "spark"):
        result = invoke("-Component", component, "-BuildOnly", "-DryRun")
        assert result.returncode == 0
        assert component in result.stdout.lower()
        assert "build" in result.stdout.lower()
        assert "rollout" not in result.stdout.lower()
        assert invoke("-Component", component, "-DryRun").returncode != 0


def test_tagged_api_rollback_uses_running_image_digest():
    script = str(SCRIPT).replace("'", "''")
    command = r'''
$tokens=$null; $errors=$null
$ast=[System.Management.Automation.Language.Parser]::ParseFile('SCRIPT_PATH',[ref]$tokens,[ref]$errors)
$fn=$ast.Find({param($x) $x -is [System.Management.Automation.Language.FunctionDefinitionAst] -and $x.Name -eq 'Resolve-RollbackImage'},$true)
if (-not $fn) { throw 'missing resolver' }
Invoke-Expression $fn.Extent.Text
$script:expectedDigest='sha256:' + ('a' * 64)
$result=Resolve-RollbackImage 'registry.example/api:tag' 'registry.example/api' $script:expectedDigest @("containerd://registry.example/api@$script:expectedDigest")
if ($result -ne "registry.example/api@$script:expectedDigest") { throw 'wrong rollback digest' }
try { Resolve-RollbackImage 'registry.example/api:tag' 'registry.example/api' $script:expectedDigest @('containerd://registry.example/api@sha256:' + ('b' * 64)); throw 'missed mismatch' } catch { if ($_.Exception.Message -eq 'missed mismatch') { throw } }
try { Resolve-RollbackImage 'registry.example/api:tag' 'registry.example/api' $script:expectedDigest @(); throw 'missed empty pods' } catch { if ($_.Exception.Message -eq 'missed empty pods') { throw } }
Write-Output 'ROLLBACK_DIGEST_OK'
'''.replace("SCRIPT_PATH", script)
    encoded = base64.b64encode(command.encode("utf-16le")).decode("ascii")
    result = subprocess.run(["powershell", "-NoProfile", "-NonInteractive", "-EncodedCommand", encoded],
                            capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, (result.stdout, result.stderr)
    assert "ROLLBACK_DIGEST_OK" in result.stdout


def test_ssm_cleanup_stops_only_matching_child_before_parent():
    script = str(SCRIPT).replace("'", "''")
    command = r'''
$tokens=$null; $errors=$null
$ast=[System.Management.Automation.Language.Parser]::ParseFile('SCRIPT_PATH',[ref]$tokens,[ref]$errors)
$fn=$ast.Find({param($x) $x -is [System.Management.Automation.Language.FunctionDefinitionAst] -and $x.Name -eq 'Stop-SsmTunnel'},$true)
if (-not $fn) { throw 'missing tunnel cleanup' }
Invoke-Expression $fn.Extent.Text
$script:stopped=@()
function Get-CimInstance { return @([pscustomobject]@{Name='session-manager-plugin.exe';ProcessId=42;CommandLine='Target i-123 localPortNumber 16443'},[pscustomobject]@{Name='other.exe';ProcessId=43;CommandLine='Target i-123 localPortNumber 16443'},[pscustomobject]@{Name='session-manager-plugin.exe';ProcessId=44;CommandLine='Target i-123 localPortNumber 16444'},[pscustomobject]@{Name='session-manager-plugin.exe';ProcessId=45;CommandLine='Target i-123 localPortNumber 164430'}) }
function Stop-Process { param($Id,[switch]$Force,$ErrorAction) $script:stopped += $Id }
Stop-SsmTunnel ([pscustomobject]@{Id=10;HasExited=$false}) 16443 'i-123'
if (($script:stopped -join ',') -ne '42,10') { throw "unsafe cleanup: $script:stopped" }
Write-Output 'SSM_CLEANUP_OK'
'''.replace("SCRIPT_PATH", script)
    encoded = base64.b64encode(command.encode("utf-16le")).decode("ascii")
    result = subprocess.run(["powershell", "-NoProfile", "-NonInteractive", "-EncodedCommand", encoded],
                            capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, (result.stdout, result.stderr)
    assert "SSM_CLEANUP_OK" in result.stdout


def test_publication_service_switch_checks_identity_version_and_selector(tmp_path):
    temp = str(tmp_path).replace("'", "''")
    script = str(SCRIPT).replace("'", "''")
    command = r'''
$tokens=$null; $errors=$null
$ast=[System.Management.Automation.Language.Parser]::ParseFile('SCRIPT_PATH',[ref]$tokens,[ref]$errors)
$fn=$ast.Find({param($x) $x -is [System.Management.Automation.Language.FunctionDefinitionAst] -and $x.Name -eq 'Set-PublicationSelector'},$true)
if (-not $fn) { throw 'missing service guard' }
Invoke-Expression $fn.Extent.Text
$common=@(); $temp='TEMP_PATH'
function Read-Native { return '{"metadata":{"uid":"service-uid","resourceVersion":"123"},"spec":{"selector":{"app":"old"}}}' }
function Invoke-Native {
  $ops=Get-Content -Raw (Join-Path $temp 'publication-selector-patch.json') | ConvertFrom-Json
  if ($ops.Count -ne 4 -or $ops[0].value -ne 'service-uid' -or $ops[1].value -ne '123' -or $ops[2].value -ne 'old' -or $ops[3].value -ne 'new') { throw 'unsafe selector patch' }
  Write-Output 'SERVICE_CAS_OK'
}
Set-PublicationSelector 'old' 'new' 'service-uid'
try { Set-PublicationSelector 'old' 'new' 'other-uid'; throw 'missing guard' } catch { if ($_.Exception.Message -eq 'missing guard') { throw } }
exit 0
'''.replace("SCRIPT_PATH", script).replace("TEMP_PATH", temp)
    encoded = base64.b64encode(command.encode("utf-16le")).decode("ascii")
    result = subprocess.run(["powershell", "-NoProfile", "-NonInteractive", "-EncodedCommand", encoded],
                            capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, (result.stdout, result.stderr)
    assert "SERVICE_CAS_OK" in result.stdout


def test_canary_dry_run_targets_the_isolated_deployment():
    result = invoke("-Component", "dashboard", "-Canary", "-DryRun")
    assert result.returncode == 0
    assert "dashboard-local-20261201-canary" in result.stdout


def test_image_patch_guards_old_image_and_resource_version(tmp_path):
    temp = str(tmp_path).replace("'", "''")
    script = str(SCRIPT).replace("'", "''")
    command = r'''
$tokens=$null; $errors=$null
$ast=[System.Management.Automation.Language.Parser]::ParseFile('SCRIPT_PATH',[ref]$tokens,[ref]$errors)
$fn=$ast.Find({param($x) $x -is [System.Management.Automation.Language.FunctionDefinitionAst] -and $x.Name -eq 'Set-DashboardImage'},$true)
Invoke-Expression $fn.Extent.Text
$common=@(); $deployment='test-dashboard'; $temp='TEMP_PATH'
function Read-Native { return '{"metadata":{"resourceVersion":"123"},"spec":{"template":{"spec":{"containers":[{"name":"other","image":"sidecar"},{"name":"dashboard","image":"old"}]}}}}' }
function Invoke-Native {
  $ops=Get-Content -Raw (Join-Path $temp 'image-patch.json') | ConvertFrom-Json
  if ($ops.Count -ne 4 -or $ops[0].value -ne '123' -or $ops[1].value -ne 'dashboard' -or $ops[2].value -ne 'old' -or $ops[3].value -ne 'new' -or $ops[3].path -ne '/spec/template/spec/containers/1/image') { throw 'unsafe patch' }
  Write-Output 'PATCH_OK'
}
Set-DashboardImage 'old' 'new'
try { Set-DashboardImage 'different' 'new'; throw 'unguarded change' } catch { if ($_.Exception.Message -eq 'unguarded change') { throw } }
exit 0
'''.replace("SCRIPT_PATH", script).replace("TEMP_PATH", temp)
    encoded = base64.b64encode(command.encode("utf-16le")).decode("ascii")
    result = subprocess.run(
        ["powershell", "-NoProfile", "-NonInteractive", "-EncodedCommand", encoded],
        capture_output=True, text=True, timeout=30,
    )
    assert result.returncode == 0, (result.stdout, result.stderr)
    assert "PATCH_OK" in result.stdout


def test_api_patch_changes_only_the_api_container(tmp_path):
    temp = str(tmp_path).replace("'", "''")
    script = str(SCRIPT).replace("'", "''")
    command = r'''
$tokens=$null; $errors=$null
$ast=[System.Management.Automation.Language.Parser]::ParseFile('SCRIPT_PATH',[ref]$tokens,[ref]$errors)
$fn=$ast.Find({param($x) $x -is [System.Management.Automation.Language.FunctionDefinitionAst] -and $x.Name -eq 'Set-DashboardImage'},$true)
Invoke-Expression $fn.Extent.Text
$common=@(); $Component='api'; $deployment='test-api'; $temp='TEMP_PATH'
function Read-Native { return '{"metadata":{"resourceVersion":"123"},"spec":{"template":{"spec":{"containers":[{"name":"proxy","image":"sidecar"},{"name":"api","image":"old"}]}}}}' }
function Invoke-Native {
  $ops=Get-Content -Raw (Join-Path $temp 'image-patch.json') | ConvertFrom-Json
  if ($ops[1].value -ne 'api' -or $ops[2].value -ne 'old' -or $ops[3].value -ne 'new' -or $ops[3].path -ne '/spec/template/spec/containers/1/image') { throw 'unsafe patch' }
  Write-Output 'API_PATCH_OK'
}
Set-DashboardImage 'old' 'new'
'''.replace("SCRIPT_PATH", script).replace("TEMP_PATH", temp)
    encoded = base64.b64encode(command.encode("utf-16le")).decode("ascii")
    result = subprocess.run(["powershell", "-NoProfile", "-NonInteractive", "-EncodedCommand", encoded],
                            capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, (result.stdout, result.stderr)
    assert "API_PATCH_OK" in result.stdout


def test_failed_rollout_restores_previous_image_with_compare_and_swap():
    script = str(SCRIPT).replace("'", "''")
    command = r'''
$ErrorActionPreference='Stop'
$tokens=$null; $errors=$null
$ast=[System.Management.Automation.Language.Parser]::ParseFile('SCRIPT_PATH',[ref]$tokens,[ref]$errors)
$fn=$ast.Find({param($x) $x -is [System.Management.Automation.Language.FunctionDefinitionAst] -and $x.Name -eq 'Invoke-DashboardRollout'},$true)
if (-not $fn) { throw 'rollout function missing' }
Invoke-Expression $fn.Extent.Text
$common=@(); $deployment='test-dashboard'; $script:state='old'; $script:rollouts=0
function Set-DashboardImage([string]$expected,[string]$desired) {
    if ($script:state -ne $expected) { throw 'compare-and-swap failed' }
    $script:state=$desired
    Write-Output "IMAGE:$desired"
}
function Invoke-Native { $script:rollouts++; if ($script:rollouts -eq 1) { throw 'rollout failed' } }
function Read-Native { return 'ok' }
try { Invoke-DashboardRollout 'old' 'new'; throw 'missing failure' } catch {
    if ($_.Exception.Message -eq 'missing failure') { throw }
}
if ($script:state -ne 'old' -or $script:rollouts -ne 2) { throw 'rollback failed' }
Write-Output 'ROLLBACK_OK'
exit 0
'''.replace("SCRIPT_PATH", script)
    encoded = base64.b64encode(command.encode("utf-16le")).decode("ascii")
    result = subprocess.run(
        ["powershell", "-NoProfile", "-NonInteractive", "-EncodedCommand", encoded],
        capture_output=True, text=True, timeout=30,
    )
    assert result.returncode == 0, (result.stdout, result.stderr)
    assert "ROLLBACK_OK" in result.stdout


def test_failed_rollout_does_not_overwrite_concurrent_update():
    script = str(SCRIPT).replace("'", "''")
    command = r'''
$ErrorActionPreference='Stop'
$tokens=$null; $errors=$null
$ast=[System.Management.Automation.Language.Parser]::ParseFile('SCRIPT_PATH',[ref]$tokens,[ref]$errors)
$fn=$ast.Find({param($x) $x -is [System.Management.Automation.Language.FunctionDefinitionAst] -and $x.Name -eq 'Invoke-DashboardRollout'},$true)
if (-not $fn) { throw 'rollout function missing' }
Invoke-Expression $fn.Extent.Text
$common=@(); $deployment='test-dashboard'; $script:state='old'; $script:rollouts=0
function Set-DashboardImage([string]$expected,[string]$desired) {
    if ($script:state -ne $expected) { throw 'compare-and-swap failed' }
    $script:state=$desired
}
function Invoke-Native { $script:rollouts++; $script:state='other'; throw 'rollout failed' }
function Read-Native { return 'ok' }
try { Invoke-DashboardRollout 'old' 'new'; throw 'missing failure' } catch {
    if ($_.Exception.Message -eq 'missing failure') { throw }
}
if ($script:state -ne 'other' -or $script:rollouts -ne 1) { throw 'overwrote concurrent update' }
Write-Output 'RACE_GUARD_OK'
exit 0
'''.replace("SCRIPT_PATH", script)
    encoded = base64.b64encode(command.encode("utf-16le")).decode("ascii")
    result = subprocess.run(
        ["powershell", "-NoProfile", "-NonInteractive", "-EncodedCommand", encoded],
        capture_output=True, text=True, timeout=30,
    )
    assert result.returncode == 0, (result.stdout, result.stderr)
    assert "RACE_GUARD_OK" in result.stdout


def test_unhealthy_http_response_triggers_rollback():
    script = str(SCRIPT).replace("'", "''")
    command = r'''
$ErrorActionPreference='Stop'
$tokens=$null; $errors=$null
$ast=[System.Management.Automation.Language.Parser]::ParseFile('SCRIPT_PATH',[ref]$tokens,[ref]$errors)
$fn=$ast.Find({param($x) $x -is [System.Management.Automation.Language.FunctionDefinitionAst] -and $x.Name -eq 'Invoke-DashboardRollout'},$true)
if (-not $fn) { throw 'rollout function missing' }
Invoke-Expression $fn.Extent.Text
$common=@(); $deployment='test-dashboard'; $script:state='old'
function Set-DashboardImage([string]$expected,[string]$desired) {
    if ($script:state -ne $expected) { throw 'compare-and-swap failed' }
    $script:state=$desired
}
function Invoke-Native { }
function Read-Native { return '<html>not a health response</html>' }
try { Invoke-DashboardRollout 'old' 'new'; throw 'missing failure' } catch {
    if ($_.Exception.Message -eq 'missing failure') { throw }
}
if ($script:state -ne 'old') { throw 'health failure did not roll back' }
Write-Output 'HEALTH_ROLLBACK_OK'
exit 0
'''.replace("SCRIPT_PATH", script)
    encoded = base64.b64encode(command.encode("utf-16le")).decode("ascii")
    result = subprocess.run(
        ["powershell", "-NoProfile", "-NonInteractive", "-EncodedCommand", encoded],
        capture_output=True, text=True, timeout=30,
    )
    assert result.returncode == 0, (result.stdout, result.stderr)
    assert "HEALTH_ROLLBACK_OK" in result.stdout


def test_api_rollout_checks_api_health_and_rolls_back_on_failure():
    script = str(SCRIPT).replace("'", "''")
    command = r'''
$ErrorActionPreference='Stop'
$tokens=$null; $errors=$null
$ast=[System.Management.Automation.Language.Parser]::ParseFile('SCRIPT_PATH',[ref]$tokens,[ref]$errors)
$fn=$ast.Find({param($x) $x -is [System.Management.Automation.Language.FunctionDefinitionAst] -and $x.Name -eq 'Invoke-DashboardRollout'},$true)
Invoke-Expression $fn.Extent.Text
$common=@(); $Component='api'; $deployment='test-api'; $script:state='old'; $script:checked=$false
function Set-DashboardImage([string]$expected,[string]$desired) {
  if ($script:state -ne $expected) { throw 'compare-and-swap failed' }
  $script:state=$desired
}
function Invoke-Native { }
function Read-Native([string]$exe,[string[]]$nativeArgs) {
  if ($exe -ne 'kubectl' -or $nativeArgs -notcontains 'deployment/test-api' -or $nativeArgs -notcontains 'api') { throw 'wrong health target' }
  $script:checked=$true
  return 'unhealthy'
}
try { Invoke-DashboardRollout 'old' 'new'; throw 'missing failure' } catch {
  if ($_.Exception.Message -eq 'missing failure') { throw }
}
if (-not $script:checked -or $script:state -ne 'old') { throw 'API health rollback failed' }
Write-Output 'API_HEALTH_ROLLBACK_OK'
'''.replace("SCRIPT_PATH", script)
    encoded = base64.b64encode(command.encode("utf-16le")).decode("ascii")
    result = subprocess.run(["powershell", "-NoProfile", "-NonInteractive", "-EncodedCommand", encoded],
                            capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, (result.stdout, result.stderr)
    assert "API_HEALTH_ROLLBACK_OK" in result.stdout
