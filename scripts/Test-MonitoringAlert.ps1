param([int]$TimeoutSeconds = 220, [string]$EnvFile = '.env')

$ErrorActionPreference = 'Stop'
$root = Split-Path $PSScriptRoot -Parent
$compose = @('--context', 'default', 'compose', '--env-file', (Resolve-Path -LiteralPath $EnvFile).Path,
    '-f', (Join-Path $root 'infra/compose.monitoring.yaml'))
$drill = Join-Path $root 'local-state/alert-drill'
$null = New-Item -ItemType Directory -Force -Path $drill
$config = Get-Content -Raw -LiteralPath (Join-Path $root 'infra/monitoring/prometheus.yaml')
$faultConfig = $config.Replace('      - targets: [doris:8030, doris:8040]', @'
      - targets: [doris:8030]
      - targets: [doris:1]
        labels:
          instance: doris:8040
'@)
if ($faultConfig -eq $config) { throw 'Doris BE scrape target is missing' }
$drillConfig = Join-Path $drill 'prometheus.yaml'
[IO.File]::WriteAllText($drillConfig, $faultConfig)
$override = Join-Path $drill 'compose.yaml'
@'
services:
  prometheus:
    volumes:
      - ../local-state/alert-drill/prometheus.yaml:/etc/prometheus/prometheus.yml:ro
'@ | Set-Content -Encoding utf8NoBOM -LiteralPath $override

$started = [DateTimeOffset]::UtcNow.ToString('o')
$receiver = 'ecommerce-lakehouse-alert-receiver-1'
$alertName = 'LakehouseTargetUnavailable'
$targetInstance = 'doris:8040'
$evidence = [ordered]@{
    method = 'Scrape connectivity fault injected only in this project Prometheus configuration'
    started_at = $started
    firing = $null
    resolved = $null
    configured_targets_recovered = $false
}

function Find-Delivery([string]$Status, [string]$NotBefore) {
    $lines = & docker --context default logs --since $NotBefore $receiver
    if ($LASTEXITCODE -ne 0) { throw 'Could not read Alertmanager receiver logs' }
    foreach ($line in $lines) {
        if ($line -notmatch '^\{') { continue }
        $message = $line | ConvertFrom-Json
        if ($message.status -eq $Status -and ($message.alerts | Where-Object {
            $_.labels.alertname -eq $alertName -and $_.labels.instance -eq $targetInstance
        })) { return $message }
    }
}

try {
    & docker @compose -f $override up -d --no-deps prometheus
    if ($LASTEXITCODE -ne 0) { throw 'Prometheus fault configuration could not be applied' }
    $deadline = [DateTimeOffset]::UtcNow.AddSeconds($TimeoutSeconds)
    do {
        $evidence.firing = Find-Delivery 'firing' $started
        if (!$evidence.firing) { Start-Sleep -Seconds 5 }
    } until ($evidence.firing -or [DateTimeOffset]::UtcNow -ge $deadline)
    $recoveredAfter = [DateTimeOffset]::UtcNow.ToString('o')
    [IO.File]::WriteAllText($drillConfig, $config)
    & docker @compose -f $override kill -s SIGHUP prometheus
    if ($LASTEXITCODE -ne 0) { throw 'Prometheus could not reload the original scrape targets' }
    $deadline = [DateTimeOffset]::UtcNow.AddSeconds($TimeoutSeconds)
    do {
        try {
            $targets = (Invoke-RestMethod 'http://127.0.0.1:19090/api/v1/targets' -TimeoutSec 3).data.activeTargets
            $healthy = @($targets | Where-Object { $_.health -eq 'up' } | ForEach-Object { $_.labels.instance })
            $evidence.configured_targets_recovered = @('doris:8030','doris:8040','jobmanager:9249','taskmanager:9249' |
                Where-Object { $_ -notin $healthy }).Count -eq 0
        } catch {
            $evidence.configured_targets_recovered = $false
        }
        $evidence.resolved = Find-Delivery 'resolved' $recoveredAfter
        if ($evidence.configured_targets_recovered -and $evidence.resolved) { break }
        Start-Sleep -Seconds 5
    } until ([DateTimeOffset]::UtcNow -ge $deadline)
} finally {
    & docker @compose up -d --no-deps prometheus
    if ($LASTEXITCODE -ne 0) { throw 'Restore of the original Prometheus scrape configuration failed' }
}
$evidence | ConvertTo-Json -Depth 10 | Set-Content -Encoding utf8NoBOM (Join-Path $root 'reports/audit/monitoring_alert_delivery.json')
if (!$evidence.firing -or !$evidence.configured_targets_recovered -or !$evidence.resolved) {
    throw 'Alert firing, scrape recovery or resolution delivery was not proven'
}
$evidence | ConvertTo-Json -Depth 10
