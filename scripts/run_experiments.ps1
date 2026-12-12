# Skrip benchmark otomatis untuk membandingkan mode Distributed vs Centralized
# pada 3 tingkat beban: low, medium, dan high.
# Jalankan dari root proyek: .\scripts\run_experiments.ps1

$ErrorActionPreference = "Stop"

$Scenarios = @(
    @{ Name = "low";    SensorsPerZone = "2";  IntervalMs = "500"; DurationSec = "20" },
    @{ Name = "medium"; SensorsPerZone = "10"; IntervalMs = "100"; DurationSec = "20" },
    @{ Name = "high";   SensorsPerZone = "25"; IntervalMs = "50";  DurationSec = "20" }
)

$Modes = @("distributed", "centralized")

Write-Host "=== Memulai Benchmark Eksperimen (6 Run) ===" -ForegroundColor Cyan

foreach ($sc in $Scenarios) {
    foreach ($mode in $Modes) {
        $expName = "$($sc.Name)_$mode"
        Write-Host "`n---> Menjalankan skenario: $expName (sensors/zone=$($sc.SensorsPerZone), interval=$($sc.IntervalMs)ms, durasi=$($sc.DurationSec)s)" -ForegroundColor Yellow

        $env:SENSORS_PER_ZONE = $sc.SensorsPerZone
        $env:PUBLISH_INTERVAL_MS = $sc.IntervalMs
        $env:SIM_DURATION_SECONDS = $sc.DurationSec
        $env:STARTUP_DELAY_SECONDS = "2.0"
        $env:WINDOW_SECONDS = "5.0"
        $env:ANOMALY_RATE = "0.10"
        $env:RANDOM_SEED = "42"
        $env:EXPERIMENT_NAME = $expName

        try {
            docker compose --profile $mode up -d
            # Tunggu: startup delay (2s) + durasi simulasi (20s) + drain window akhir (7s)
            $waitSec = [int]$sc.DurationSec + 9
            Write-Host "Menunggu $waitSec detik hingga simulasi & flush window selesai..."
            Start-Sleep -Seconds $waitSec
        }
        finally {
            docker compose --profile $mode down
        }
    }
}

# Bersihkan environment variable sementara di sesi PowerShell
Remove-Item Env:SENSORS_PER_ZONE, Env:PUBLISH_INTERVAL_MS, Env:SIM_DURATION_SECONDS, `
            Env:STARTUP_DELAY_SECONDS, Env:WINDOW_SECONDS, Env:ANOMALY_RATE, `
            Env:RANDOM_SEED, Env:EXPERIMENT_NAME -ErrorAction SilentlyContinue

Write-Host "`n=== Seluruh Benchmark Selesai! File log tersimpan di data\raw_logs\ ===" -ForegroundColor Green
Get-ChildItem .\data\raw_logs\*_summary.csv | Format-Table Name, Length
