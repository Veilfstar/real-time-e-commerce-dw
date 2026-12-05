param([Parameter(Mandatory)][string]$Path)

$resolved = (Resolve-Path -LiteralPath $Path).Path
foreach ($line in Get-Content -Encoding utf8 -LiteralPath $resolved) {
    if ($line -match '^\s*(?:#.*)?$') { continue }
    if ($line -notmatch '^([A-Z][A-Z0-9_]*)=(.*)$') {
        throw 'Expected KEY=value in platform environment file'
    }
    [Environment]::SetEnvironmentVariable($Matches[1], $Matches[2], 'Process')
}
