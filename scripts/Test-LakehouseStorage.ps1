param([switch]$FullScan)

$ErrorActionPreference = 'Stop'
$node = 'ecommerce-lakehouse-namenode-1'
$mode = & docker --context default exec $node hdfs dfsadmin -safemode get
if ($LASTEXITCODE -ne 0) { throw 'NameNode RPC unavailable' }

$checks = [ordered]@{}
$corruptBlocks = [ordered]@{}
$locations = @('/warehouse', '/flink/savepoints', '/flink/checkpoints')
if ($FullScan) { $locations += '/' }
foreach ($location in $locations) {
    $result = & docker --context default exec $node hdfs fsck $location 2>&1
    $exitCode = $LASTEXITCODE
    $lines = $result | ForEach-Object { $_.ToString() }
    $status = $lines | Select-String '^Status:\s+(\w+)' | Select-Object -First 1
    $blocks = $lines | Select-String '^\s*Corrupt blocks:\s+(\d+)' | Select-Object -First 1
    $corruptBlocks[$location] = if ($null -ne $blocks) { [int]$blocks.Matches[0].Groups[1].Value } else { $null }
    $reported = if ($null -ne $status) { $status.Matches[0].Groups[1].Value } else { 'UNKNOWN' }
    $checks[$location] = if ($corruptBlocks[$location] -gt 0 -or $reported -eq 'CORRUPT') {
        'CORRUPT'
    } elseif ($exitCode -eq 0) {
        $reported
    } else {
        'UNKNOWN'
    }
}
$writable = ($mode -join ' ') -match 'Safe mode is OFF'
[ordered]@{ name_node_writable = $writable; paths = $checks; corrupt_blocks = $corruptBlocks } | ConvertTo-Json -Depth 4
if (-not $writable -or @($checks.Values | Where-Object { $_ -ne 'HEALTHY' }).Count) { exit 12 }
