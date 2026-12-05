param([switch]$CheckOnly)

$ErrorActionPreference = 'Stop'
$root = Split-Path $PSScriptRoot -Parent
$composeFiles = @('-p', 'ecommerce-openmetadata',
    '-f', (Join-Path $root 'local-state/openmetadata/docker-compose-postgres.yml'),
    '-f', (Join-Path $root 'infra/compose.openmetadata-local.yaml'))

$server = & docker --context default version --format '{{.Server.Version}}'
if ($LASTEXITCODE -ne 0 -or -not $server) {
    throw 'Docker Desktop is unavailable. Governance was not started.'
}
$memory = & wsl.exe -d docker-desktop -e cat /proc/meminfo
if ($LASTEXITCODE -ne 0 -or (($memory -join "`n") -notmatch '(?m)^MemAvailable:\s+(\d+) kB')) {
    throw 'Docker WSL available memory could not be measured.'
}
$availableMiB = [math]::Floor([long]$Matches[1] / 1024)
$minimumMiB = 4608
$capacity = [ordered]@{docker_server=$server; available_mib=$availableMiB; minimum_mib=$minimumMiB}
$capacity | ConvertTo-Json
if ($availableMiB -lt $minimumMiB) {
    throw "Governance stage needs $minimumMiB MiB available in Docker WSL. Remaining: $availableMiB MiB."
}
if ($CheckOnly) { return }

& docker --context default compose @composeFiles up -d --wait --wait-timeout 180 openmetadata-server
if ($LASTEXITCODE -ne 0) { throw 'OpenMetadata Compose startup did not reach readiness.' }
