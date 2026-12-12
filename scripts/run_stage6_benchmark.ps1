# Skrip Eksperimen Tahap 6: Perbandingan Adil Centralized vs Distributed Edge
# 5 Replikasi berpasangan (masing-masing 250 siklus x 4 sensor = 1.000 pesan mentah)
# Jalankan dari root proyek: powershell -ExecutionPolicy Bypass -File .\scripts\run_stage6_benchmark.ps1

$ErrorActionPreference = "Stop"

$Replications = 5
$Cycles = 250
$IntervalSec = 0.04
$WindowSec = 5.0
$RootDir = "C:\Users\Lois\.gemini\antigravity\scratch\air-quality-edge-mqtt"

Set-Location $RootDir

Write-Host "=== Memulai Eksperimen Tahap 6 ($Replications Replikasi Berpasangan) ===" -ForegroundColor Cyan
Write-Host "Beban tiap run: $Cycles siklus x 4 sensor (SENSOR_01..SENSOR_04) = 1.000 pesan mentah"

docker compose up -d mosquitto
if ($LASTEXITCODE -ne 0) { throw "Mosquitto gagal dijalankan. Pastikan Docker Desktop sudah running." }
Start-Sleep -Seconds 2

try {
    for ($rep = 1; $rep -le $Replications; $rep++) {
        $seed = 100 + $rep

        # --- MODE A: CENTRALIZED ---
        $expCent = "stage6_centralized_rep$rep"
        Write-Host "`n[Rep $rep/$Replications] Menjalankan CENTRALIZED ($expCent, seed=$seed)..." -ForegroundColor Yellow

        $centralCent = Start-Job -ScriptBlock {
            param($dir, $exp, $win)
            Set-Location $dir
            python -m src.central.central_server --mode centralized --experiment $exp --host localhost --log-dir data/raw_logs --window $win --duration 23
        } -ArgumentList $RootDir, $expCent, $WindowSec

        Start-Sleep -Seconds 2
        python -m src.simulator.standalone_simulator --mqtt --interval $IntervalSec --cycles $Cycles --seed $seed --log-file "data/raw_logs/${expCent}_sim.log" | Out-Null
        Wait-Job $centralCent | Out-Null
        Receive-Job $centralCent | Select-Object -Last 6
        Remove-Job $centralCent

        Start-Sleep -Seconds 2

        # --- MODE B: DISTRIBUTED EDGE ---
        $expDist = "stage6_distributed_rep$rep"
        Write-Host "`n[Rep $rep/$Replications] Menjalankan DISTRIBUTED EDGE ($expDist, seed=$seed)..." -ForegroundColor Green

        $centralDist = Start-Job -ScriptBlock {
            param($dir, $exp)
            Set-Location $dir
            python -m src.central.central_server --mode distributed --experiment $exp --host localhost --log-dir data/raw_logs --duration 23
        } -ArgumentList $RootDir, $expDist

        $edge1 = Start-Job -ScriptBlock {
            param($dir, $win)
            Set-Location $dir
            python -m src.edge.edge_node --edge-id edge_node_1 --zone-id zone1 --sensors "SENSOR_01,SENSOR_02" --host localhost --window $win --duration 20
        } -ArgumentList $RootDir, $WindowSec

        $edge2 = Start-Job -ScriptBlock {
            param($dir, $win)
            Set-Location $dir
            python -m src.edge.edge_node --edge-id edge_node_2 --zone-id zone2 --sensors "SENSOR_03,SENSOR_04" --host localhost --window $win --duration 20
        } -ArgumentList $RootDir, $WindowSec

        Start-Sleep -Seconds 2
        python -m src.simulator.standalone_simulator --mqtt --interval $IntervalSec --cycles $Cycles --seed $seed --log-file "data/raw_logs/${expDist}_sim.log" | Out-Null
        Wait-Job $edge1, $edge2, $centralDist | Out-Null
        Receive-Job $centralDist | Select-Object -Last 6
        Remove-Job $edge1, $edge2, $centralDist

        Start-Sleep -Seconds 2
    }
}
finally {
    Get-Job | Stop-Job -ErrorAction SilentlyContinue
    Get-Job | Remove-Job -ErrorAction SilentlyContinue
    docker compose down
}

Write-Host "`n=== Eksperimen Tahap 6 Selesai! File log tersimpan di data\raw_logs\ ===" -ForegroundColor Cyan
Get-ChildItem .\data\raw_logs\stage6_*_summary.csv | Format-Table Name, Length
