$ErrorActionPreference='Stop'
$root = Split-Path -Parent $PSScriptRoot
$state = Join-Path $PSScriptRoot 'smartcommerce-web.json'
$python = Join-Path $root '.venv/Scripts/python.exe'
$stdout = Join-Path $PSScriptRoot 'smartcommerce-web.log'
$stderr = Join-Path $PSScriptRoot 'smartcommerce-web-error.log'

function Healthy([int]$candidate) {
    try {
        $response = Invoke-WebRequest -Uri "http://127.0.0.1:$candidate/_stcore/health" -NoProxy -TimeoutSec 2 -ErrorAction Stop
        return ($response.StatusCode -eq 200 -and $response.Content.Trim() -eq 'ok')
    } catch { return $false }
}

& (Join-Path $PSScriptRoot 'demarrer-postgresql.ps1')
if ($LASTEXITCODE -and $LASTEXITCODE -ne 0) { throw 'Démarrage de PostgreSQL impossible.' }

if (Test-Path -LiteralPath $state) {
    $previous = Get-Content -LiteralPath $state -Raw | ConvertFrom-Json
    $active = Get-Process -Id $previous.process_id -ErrorAction SilentlyContinue
    if ($active -and $active.StartTime.ToUniversalTime().Ticks -eq [long]$previous.process_started -and (Healthy $previous.port)) {
        Write-Output "SmartCommerce est disponible sur http://127.0.0.1:$($previous.port)"
        exit 0
    }
}

$webPort = $null
foreach ($candidate in 8502..8520) {
    $socket = [System.Net.Sockets.TcpListener]::new([System.Net.IPAddress]::Loopback, $candidate)
    try {
        $socket.ExclusiveAddressUse = $true
        $socket.Start()
        $webPort = $candidate
        break
    } catch [System.Net.Sockets.SocketException] {
    } finally {
        $socket.Stop()
    }
}
if (-not $webPort) { throw 'Aucun port disponible entre 8502 et 8520.' }

$arguments = @('-m','streamlit','run','app.py',"--server.port=$webPort",'--server.address=127.0.0.1','--server.fileWatcherType=none')
$server = Start-Process -FilePath $python -ArgumentList $arguments -WorkingDirectory $root -WindowStyle Hidden -RedirectStandardOutput $stdout -RedirectStandardError $stderr -PassThru
$processStarted = $server.StartTime.ToUniversalTime().Ticks.ToString()
for ($i=0; $i -lt 40; $i++) {
    $server.Refresh()
    if ($server.HasExited) { throw 'Le démarrage de SmartCommerce a échoué. Consultez var/smartcommerce-web-error.log.' }
    if (Healthy $webPort) {
        @{process_id=$server.Id; process_started=$processStarted; port=$webPort} | ConvertTo-Json | Set-Content -LiteralPath $state -Encoding utf8
        Write-Output "SmartCommerce est disponible sur http://127.0.0.1:$webPort"
        exit 0
    }
    Start-Sleep -Milliseconds 400
}
throw 'Le serveur SmartCommerce ne répond pas encore.'
