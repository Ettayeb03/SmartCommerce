$ErrorActionPreference = 'Stop'
$pg = 'C:\Program Files\PostgreSQL\17\bin\pg_ctl.exe'
$cluster = Join-Path $PSScriptRoot 'postgresql'
& $pg -D $cluster status *> $null
if ($LASTEXITCODE -ne 0) {
    & $pg -D $cluster -l (Join-Path $PSScriptRoot 'postgresql.log') -w start
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
} else { Write-Output 'PostgreSQL SmartCommerce est actif.' }
