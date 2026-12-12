# Dokumentasi Teknis & Hasil Eksperimen
**Judul Penelitian**: Simulasi Sistem Pemantauan Kualitas Udara Berbasis Internet of Things dengan Arsitektur Edge Computing Terdistribusi Menggunakan MQTT  
**Mata Kuliah**: Komputasi Paralel Terdistribusi

---

## 1. Arsitektur Sistem (Dual-Mode)

Sistem dirancang menggunakan pendekatan **Dual-Mode** agar arsitektur **Distributed Edge** dapat dibandingkan secara adil (*apples-to-apples*) terhadap arsitektur **Centralized Baseline** di atas simulator dan broker yang identik.

```text
MODE A: DISTRIBUTED EDGE (--profile distributed)
[Sensor Sim Zona 1] ──(raw)──▶ [Mosquitto Broker] ──▶ [Edge Node 1] ──(summary/alert)──▶ [Mosquitto Broker] ──▶ [Central Server (Distributed)]
[Sensor Sim Zona 2] ──(raw)──▶ [Mosquitto Broker] ──▶ [Edge Node 2] ──(summary/alert)──↗

MODE B: CENTRALIZED BASELINE (--profile centralized)
[Sensor Sim Zona 1] ──(raw)──▶ [Mosquitto Broker] ──▶ [Central Server (Centralized: Validasi + Filter + Agregasi + Simpan)]
[Sensor Sim Zona 2] ──(raw)──↗
```

---

## 2. Struktur Folder Proyek

```text
air-quality-edge-mqtt/
├── config/
│   └── mosquitto/
│       └── mosquitto.conf           # Konfigurasi MQTT Broker Eclipse Mosquitto 2.0 (port 1883)
├── data/
│   ├── raw_logs/                    # Output log CSV per batch & ringkasan per eksperimen
│   └── results/                     # Output comparison_table.csv & grafik PNG (300 DPI)
├── docs/
│   └── TECHNICAL_REPORT.md          # Dokumen teknis & hasil eksperimen
├── scripts/
│   └── run_experiments.ps1          # Skrip otomatisasi benchmark 6 run (Low, Medium, High)
├── src/
│   ├── common/
│   │   ├── config.py                # Hirarki topik MQTT, batas fisik sensor, ambang AQI
│   │   ├── mqtt_utils.py            # Utilitas koneksi & auto-subscribe MQTT dengan retry
│   │   └── processor.py             # Validasi, filter outlier IQR, agregasi window, klasifikasi AQI
│   ├── simulator/
│   │   └── sensor_simulator.py      # Simulator multi-thread per sensor + injeksi anomali deterministik
│   ├── edge/
│   │   └── edge_node.py             # Edge Node paralel independen per zona + tumbling window
│   ├── central/
│   │   └── central_server.py        # Central Server dual-mode (distributed & centralized) + logger CSV
│   └── evaluation/
│       └── evaluate.py              # Analisis Pandas & generasi 3 grafik Matplotlib
├── tests/
│   ├── test_processor.py            # Unit test validasi, IQR filter, klasifikasi, agregasi
│   ├── test_edge_worker.py          # Unit test buffering Edge Node & alert/summary publish
│   ├── test_central_server.py       # Unit test Central Server mode distributed & centralized
│   └── test_evaluation.py           # Unit test modul evaluasi & generasi grafik
├── Dockerfile                       # Image Python 3.12-slim bersama untuk seluruh layanan Python
├── docker-compose.yml               # Orkestrasi container dengan profiles distributed & centralized
├── requirements.txt                 # Dependensi Python (paho-mqtt, numpy, pandas, matplotlib, psutil)
└── .env.example                     # Template environment variable konfigurasi simulasi
```

---

## 3. Mekanisme Komunikasi MQTT

- **Broker**: Eclipse Mosquitto (`eclipse-mosquitto:2.0`) pada port `1883`, `allow_anonymous true` untuk simulasi lokal terisolasi di jaringan bridge `airquality-net`.
- **Reliability**: Menggunakan **MQTT QoS 1 (*At Least Once*)** agar tidak terjadi kehilangan pesan diam-diam yang memengaruhi perhitungan *throughput*.
- **Hirarki Topik**:
  - Data mentah sensor: `airquality/raw/{zone_id}/{sensor_id}`
    - `edge-node-1` berlangganan `airquality/raw/zone1/#`
    - `edge-node-2` berlangganan `airquality/raw/zone2/#`
    - `central-server-centralized` berlangganan `airquality/raw/#`
  - Ringkasan dari Edge ke Central: `airquality/edge/{edge_id}/summary`
  - Peringatan kritis dari Edge ke Central: `airquality/edge/{edge_id}/alert` (dipicu saat status `"Tidak Sehat"` atau `"Berbahaya"`)
- **Skema Payload Utama**:
  - **Raw JSON**: `msg_id`, `sensor_id`, `zone_id`, `seq`, `ts_created_ns`, `pm25`, `pm10`, `temp`, `humidity`.
  - **Summary JSON**: `batch_id`, `processor_id`, `zone_id`, `window_start_ns`, `window_end_ns`, `first_raw_ts_ns`, `last_raw_ts_ns`, `raw_count`, `valid_count`, `invalid_count`, `outlier_count`, `dropped_count`, `raw_bytes_in`, `avg_pm25`, `max_pm25`, `min_pm25`, `avg_pm10`, `avg_temp`, `avg_humidity`, `aqi_status`, `proc_time_ms`, `edge_cpu_time_s`, `ts_processed_ns`, `ts_edge_sent_ns`.

---

## 4. Keputusan Teknis & Pembuktian Konsep Paralel-Terdistribusi

1. **Isolasi Proses & Jaringan via Docker Compose**: Setiap komponen (*broker*, *simulator*, *edge-node-1*, *edge-node-2*, *central-server*) berjalan sebagai container terpisah tanpa *shared memory* dan hanya berkomunikasi via *message passing* TCP/IP (MQTT).
2. **SPMD (*Single Program, Multiple Data*) & Sharding**: `edge-node-1` dan `edge-node-2` menjalankan kode `src/edge/edge_node.py` yang identik secara paralel pada partisi data berbeda (`zone1` dan `zone2`).
3. **Pipeline Parallelism & Thread-Safe Buffering**: Pada `EdgeNodeWorker`, callback MQTT mengisi buffer secara asinkron sementara loop *tumbling window* (`WINDOW_SECONDS=5.0`) melakukan *atomic buffer swap* untuk memproses NumPy tanpa memblokir penerimaan pesan berikutnya.
4. **Algoritma Pemrosesan Identik (`src/common/processor.py`)**: Fungsi `process_window()` (validasi batas fisik, filter outlier *Interquartile Range/IQR* $1.5 \times \text{IQR}$, agregasi statistik, dan klasifikasi AQI) dipakai bersama oleh Edge Node dan Central Server (mode *centralized*) agar perbandingan beban komputasi valid.
5. **Reprodusibilitas Simulator**: `sensor_simulator.py` memakai `random.Random(seed + sensor_index * 1009)` sehingga urutan nilai sensor dan rasio injeksi anomali (`ANOMALY_RATE=0.10`: nilai negatif, batas fisik ekstrem, kelembapan >100%, `null`, dan *spike* IQR) identik di kedua mode.
6. **Pengukuran Metrik Non-Blocking**: Seluruh log batch disimpan di memori selama simulasi dan diekspor ke CSV secara periodik serta saat shutdown; baseline `psutil.Process().cpu_times()` di-reset setelah handshake MQTT untuk mengisolasi CPU time pemrosesan.

---

## 5. Cara Menjalankan Simulasi & Pengujian

### A. Unit Test (Host Windows)
```powershell
python -m unittest discover -s tests -v
```

### B. Build & Jalankan Mode Secara Manual
```powershell
docker compose --profile distributed --profile centralized build
docker compose --profile distributed up -d
# atau untuk mode centralized:
docker compose --profile centralized up -d
```

### C. Jalankan Benchmark Otomatis (6 Skenario) & Evaluasi Grafik
```powershell
powershell -ExecutionPolicy Bypass -File .\scripts\run_experiments.ps1
python -m src.evaluation.evaluate
```

---

## 6. Hasil Pengujian & Evaluasi

### 6.1 Verifikasi Unit Test
Seluruh **15 unit test** pada `tests/` (`test_processor.py`, `test_edge_worker.py`, `test_central_server.py`, `test_evaluation.py`, `test_standalone_simulator.py`, `test_stage6_evaluation.py`) berjalan sukses (`Ran 15 tests in 8.158s OK`).

### 6.2 Uji Isolasi Kegagalan (*Fault Isolation*)
Saat sistem berjalan pada mode `distributed` dan `aq-edge-node-1` dihentikan paksa (`docker compose stop edge-node-1`):
- `edge1/zone1` menyelesaikan flush buffer terakhirnya lalu berhenti.
- `aq-edge-node-2` dan `aq-central-distributed` **tetap beroperasi normal** tanpa error, memproses dan meneruskan ringkasan `zone2` (`raw=20 -> 1 msg`) pada jendela waktu berikutnya.

### 6.3 Hasil Benchmark Multi-Beban (Durasi Simulasi 20s, Window 5.0s, Anomaly Rate 10%)

| Skenario | Mode | Total Raw Msgs | Pesan ke Central | Reduksi Pesan | Total Raw Bytes | Byte ke Central | Reduksi Byte | Avg Edge Proc (ms) | Avg Central Proc (ms) | Avg Last-Raw Latency (ms) | Avg Win-End Latency (ms) | Throughput (msg/s) | Central CPU Time (s) | Peak RSS (MB) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **Low** (4 sensor, 500ms) | Centralized | 160 | 160 | 0.00% | 30.447 | 30.447 | 0.00% | 0.0000 | 0.8269 | 1008.2076 | 1.5502 | 5.60 | 0.12 | 76.86 |
| **Low** (4 sensor, 500ms) | Distributed | 160 | 10 | **93.75%** | 30.447 | 6.002 | **80.29%** | 3.6223 | **0.0375** | 714.7248 | 5.2641 | 5.68 | **0.04** | 75.88 |
| **Medium** (20 sensor, 100ms) | Centralized | 3.972 | 3.972 | 0.00% | 760.887 | 760.887 | 0.00% | 0.0000 | 2.8929 | 714.9803 | 4.8304 | 139.00 | 1.08 | 77.77 |
| **Medium** (20 sensor, 100ms) | Distributed | 3.972 | 10 | **99.75%** | 760.887 | 6.083 | **99.20%** | 4.7826 | **0.0175** | 668.8152 | 12.0656 | 139.29 | **0.05** | 76.93 |
| **High** (50 sensor, 50ms) | Centralized | 19.761 | 19.761 | 0.00% | 3.796.130 | 3.796.130 | 0.00% | 0.0000 | 8.6079 | 745.0258 | 13.1363 | 694.48 | 4.00 | 82.36 |
| **High** (50 sensor, 50ms) | Distributed | 19.754 | 10 | **99.95%** | 3.794.783 | 6.132 | **99.84%** | 11.6324 | **0.0215** | 648.9761 | 14.1512 | 693.45 | **0.04** | 77.24 |

### 6.4 Artefak Visualisasi Multi-Beban
Grafik perbandingan tersimpan pada direktori `data/results/`:
- `chart_1_data_reduction.png`
- `chart_2_processing_cpu.png`
- `chart_3_latency_throughput.png`

### 6.5 Eksperimen Terkontrol Multi-Replikasi (Tahap 6: $N=5$, `SENSOR_01..SENSOR_04`)
Pengujian berpasangan sebanyak **5 replikasi** (`250` siklus $\times$ `4` sensor = `1.000` pesan mentah per run, `seed = 101..105`, `interval = 0.04s`, `window = 5.0s`) menghasilkan statistik berikut (`Mean ± Std`):

| Metrik Evaluasi | Centralized (`Mean ± Std`) | Distributed Edge (`Mean ± Std`) | Perubahan / Penghematan |
|---|---:|---:|---|
| **Total Pesan Mentah** | `1000.0 ± 0.0` | `1000.0 ± 0.0` | Input identik 100% |
| **Total Byte Mentah (B)** | `212.491,0 ± 16,55` | `212.491,0 ± 16,55` | Input identik 100% |
| **Pesan Diterima Central** | `1000.0 ± 0.0` | **`8.0 ± 0.0`** | **Reduksi 99,20%** |
| **Volume Data ke Central (B)** | `212.491,0 ± 16,55` | **`6.326,8 ± 3,77`** | **Reduksi 97,02%** |
| **Central Processing Time (ms/win)** | `1,9693 ± 0,8226` | **`0,0250 ± 0,0043`** | **~78,8× lebih ringan** |
| **Edge Processing Time (ms/win)** | `0,0000 ± 0,0000` | `6,0978 ± 1,5027` | Diproses paralel di Edge 1 & 2 |
| **End-to-End Latency (`last_raw`, ms)** | `1187,3640 ± 76,1319` | **`984,5926 ± 65,0556`** | **17,1% lebih rendah** |
| **Win-End Latency (ms)** | `3,1083 ± 1,6734` | `18,0580 ± 3,3956` | *Trade-off* extra hop MQTT (+14,95 ms) |
| **Throughput Sistem (msg/s)** | `43,460 ± 0,0100` | `43,456 ± 0,0152` | Setara (keduanya melayani penuh) |
| **Central CPU Time (s)** | `0,3812 ± 0,0501` | **`0,0531 ± 0,0085`** | **Hemat 86,1%** |
| **Central CPU Utilization (% 1 core)** | `1,658 ± 0,2184` | **`0,228 ± 0,0383`** | **Hemat 86,2% (~7,3× lebih ringan)** |

Artefak hasil Tahap 6 di `data/results/`:
- `stage6_replications.csv` & `stage6_summary_stats.csv`
- `stage6_summary_dashboard.png`, `stage6_chart_1_latency_processing.png`, `stage6_chart_2_throughput_cpu.png`, `stage6_chart_3_data_reduction.png`

---

## 7. Kesimpulan Teknis

1. **Efisiensi Bandwidth & Komunikasi**: Pada beban tinggi (~694 msg/s), agregasi dan penyaringan anomali di Edge memangkas lalu lintas ke Central Server hingga **99,95% pesan** dan **99,84% volume data**, membuat beban komunikasi server pusat tetap konstan meskipun jumlah sensor bertambah 12,5× (dari 4 ke 50 sensor).
2. **Offloading Komputasi Central Server**: Waktu CPU Central Server pada beban tinggi turun sebesar **99,0%** (dari `4,00 s` menjadi `0,04 s`), dan waktu pemrosesan per batch di Central turun dari `8,6079 ms` menjadi `0,0215 ms`.
3. **Ketahanan Sistem**: Pemisahan Edge Node per zona memberikan isolasi kegagalan (*fault isolation*) sehingga gangguan pada satu zona tidak menghentikan pemrosesan zona lain maupun Central Server.
