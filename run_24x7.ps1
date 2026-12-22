# run_24x7.ps1 — Auto-restarting 24/7 runner for FluentSignalCopier (cTrader + Telegram)
$ErrorActionPreference = "Continue"
Set-Location $PSScriptRoot

New-Item -ItemType Directory -Force -Path "logs" | Out-Null
$env:PYTHONIOENCODING = "utf-8"

Write-Host "Starting FluentSignalCopier 24/7 watchdog (Ctrl+C to stop)..." -ForegroundColor Green

while ($true) {
    $ts = Get-Date -Format "yyyy-MM-dd HH:mm:ss"
    Add-Content -Path "logs\bridge_24x7.log" -Value "[$ts] Starting telegram_bridge.py..."
    python -u telegram_bridge.py 2>&1 | Tee-Object -FilePath "logs\bridge_24x7.log" -Append
    $exitCode = $LASTEXITCODE
    $tsEnd = Get-Date -Format "yyyy-MM-dd HH:mm:ss"
    Write-Warning "[$tsEnd] telegram_bridge.py exited (code=$exitCode). Restarting in 5 seconds..."
    Add-Content -Path "logs\bridge_24x7.log" -Value "[$tsEnd] Exited (code=$exitCode). Restarting in 5s..."
    Start-Sleep -Seconds 5
}
