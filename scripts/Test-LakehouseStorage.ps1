$ErrorActionPreference = 'Stop'
$node = 'ecommerce-lakehouse-namenode-1'
$mode = & docker --context default exec $node hdfs dfsadmin -safemode get
if ($LASTEXITCODE -ne 0) { throw 'NameNode RPC unavailable' }

$checks = [ordered]@{}
foreach ($location in @('/warehouse', '/flink/savepoints', '/flink/checkpoints')) {
    $result = & docker --context default exec $node hdfs fsck $location 2>&1
    $status = $result | ForEach-Object { $_.ToString() } | Select-String '^Status:\s+(\w+)' | Select-Object -First 1
    $checks[$location] = if ($null -eq $status) { 'UNKNOWN' } else { $status.Matches[0].Groups[1].Value }
}
$writable = ($mode -join ' ') -match 'Safe mode is OFF'
[ordered]@{ name_node_writable = $writable; paths = $checks } | ConvertTo-Json -Depth 4
if (-not $writable -or @($checks.Values | Where-Object { $_ -ne 'HEALTHY' }).Count) { exit 12 }
