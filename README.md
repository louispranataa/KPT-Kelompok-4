# Simulasi Sistem Pemantauan Kualitas Udara Berbasis IoT dengan Arsitektur Edge Computing Terdistribusi Menggunakan MQTT

Proyek tugas kelompok (Kelompok 4) mata kuliah **Komputasi Paralel Terdistribusi** (*Distributed and Parallel Computing*). Repository ini berisi kode sumber, konfigurasi Docker & MQTT, skrip eksperimen, unit test, serta dokumentasi teknis prototipe simulasi pemantauan kualitas udara.

> **Catatan Penting (Batasan Simulasi):** Seluruh sensor pada proyek ini merupakan **sensor virtual dengan data sintetis** (tidak menggunakan sensor fisik). Seluruh sistem dijalankan sebagai **simulasi lokal pada satu laptop** melalui jaringan *loopback* dan *Docker bridge network*, bukan *deployment cloud* maupun pengujian performa jaringan fisik pada beberapa komputer terpisah.

---

## 1. Latar Belakang Singkat & Tujuan Simulasi

Pada sistem pemantauan kualitas udara berbasis *Internet of Things* (IoT), pengiriman seluruh data mentah dari banyak sensor secara langsung ke satu server pusat berpotensi meningkatkan beban komunikasi jaringan dan beban pemrosesan pada server pusat.

**Tujuan simulasi ini adalah:**
1. Merancang dan mengimplementasikan prototipe sistem pemantauan kualitas udara berbasis MQTT dengan arsitektur **Distributed Edge Computing**.
2. Membandingkan kinerja **Centralized Processing** dan **Distributed Edge Processing** secara adil (*apples-to-apples*) di atas pembangkit data, protokol komunikasi, dan algoritma pemrosesan yang sama.
3. Mengukur *data reduction*, *processing time*, *CPU utilization* (basis 1 core), *window-end latency*, *throughput*, serta menguji ketahanan isolasi kegagalan (*fault isolation*).

---

## 2. Teknologi yang Digunakan

| Komponen / Pustaka | Versi Teruji | Fungsi |
|---|---|---|
| Python | `3.12.6` | Bahasa pemrograman utama |
| Eclipse Mosquitto | `2.0` (Docker) | MQTT Broker (`port 1883`, `QoS 1`) |
| Paho-MQTT | `2.2.0` | Pustaka klien komunikasi *publish–subscribe* |
| NumPy | `2.5.4` | Perhitungan IQR *outlier filtering* dan agregasi statistik |
| Pandas | `3.1.1` | Pencatatan log CSV dan pengolahan tabel hasil |
| Matplotlib | `3.11.2` | Pembuatan grafik perbandingan evaluasi (300 DPI) |
| `psutil` | `7.2.2` | Pengukuran waktu CPU proses dan penggunaan memori |
| Docker & Docker Compose | `28.4.0` & `v2.39.4` | Kontainerisasi broker Mosquitto dan orkestrasi uji multi-beban |

---

## 3. Arsitektur Sistem & Perbandingan Dua Mode

Sistem mendukung **dua mode eksekusi** menggunakan algoritma pemrosesan bersama pada `src/common/processor.py`:

```text
MODE A: DISTRIBUTED EDGE PROCESSING
[SENSOR_01, SENSOR_02 (zone1)] ──(raw JSON)──▶ [Mosquitto :1883] ──▶ [Edge Node 1] ──(summary/alert)──▶ [Mosquitto] ──▶ [Central Server]
[SENSOR_03, SENSOR_04 (zone2)] ──(raw JSON)──▶ [Mosquitto :1883] ──▶ [Edge Node 2] ──(summary/alert)──↗

MODE B: CENTRALIZED PROCESSING (Baseline)
[SENSOR_01..04 (zone1 & zone2)] ──(raw JSON)──▶ [Mosquitto :1883] ──▶ [Central Server (Validasi + Filter IQR + Agregasi + Simpan CSV)]
```

### Perbedaan Centralized Processing vs Distributed Edge Processing
- **Centralized Processing**: Seluruh data mentah sensor dikirim langsung ke `CentralServerWorker` (`airquality/raw/#`). Server pusat menanggung seluruh pekerjaan validasi, penyaringan *outlier*, agregasi per zona, klasifikasi kualitas udara, dan penyimpanan CSV.
- **Distributed Edge Processing**: Data mentah diproses terlebih dahulu oleh dua Edge Node independen secara paralel (*Single Program, Multiple Data* / SPMD). `CentralServerWorker` hanya menerima ringkasan periodik (`airquality/edge/+/summary`) dan peringatan (`airquality/edge/+/alert`), melakukan deduplikasi, menggabungkan status lintas zona, dan menyimpan hasil ke CSV **tanpa mengulang pemrosesan Edge**.

### Pembagian Tugas Dua Edge Nodes
| Edge Node | Zona | Sensor Tanggung Jawab | Topik Subscribe | Topik Publish |
|---|---|---|---|---|
| **Edge Node 1** (`edge_node_1`) | `zone1` | `SENSOR_01`, `SENSOR_02` | `airquality/raw/zone1/SENSOR_01..02` | `airquality/edge/edge_node_1/summary` & `.../alert` |
| **Edge Node 2** (`edge_node_2`) | `zone2` | `SENSOR_03`, `SENSOR_04` | `airquality/raw/zone2/SENSOR_03..04` | `airquality/edge/edge_node_2/summary` & `.../alert` |

---

## 4. Mekanisme Komunikasi MQTT & Alur Pemrosesan Data

1. **Pembangkitan Data Sensor**: Menghasilkan parameter `pm25`, `pm10`, `temperature`/`temp`, `humidity`, `timestamp`, dan `ts_created_ns`.
2. **Publikasi MQTT**: Payload JSON dikirim melalui Eclipse Mosquitto (`port 1883`, `QoS 1`).
3. **Buffering Thread-Safe**: `EdgeNodeWorker` (atau `CentralServerWorker` pada mode *centralized*) menampung pesan ke buffer terlindungi `threading.Lock` dan melakukan *atomic buffer swap* setiap **tumbling window 5,0 detik**.
4. **Validasi Data (`validate_reading`)**: Memeriksa kelengkapan field wajib, tipe numerik *finite*, dan batas fisik wajar (`pm25`: `0–1000`, `pm10`: `0–1500`, `temp`: `-10–60`, `humidity`: `0–100`).
5. **Filter Outlier (`filter_outliers`)**: Membuang *spike* pada `pm25` dan `pm10` menggunakan metode *Interquartile Range* (**IQR `1,5`**) untuk jendela dengan $\ge 4$ rekaman.
6. **Agregasi & Klasifikasi (`process_window`)**: Menghitung `avg`, `min`, `max` via NumPy, serta menentukan 5 kategori kualitas udara (*Baik*, *Sedang*, *Tidak Sehat (Sensitif)*, *Tidak Sehat*, *Berbahaya*) berdasarkan ambang konsentrasi **U.S. EPA $\text{PM}_{2.5}$ dan $\text{PM}_{10}$**.
7. **Deduplikasi & Penyimpanan (`CentralServerWorker`)**: Mencegah duplikasi pesan dengan kunci unik `"{edge_node_id}:{batch_id}"`, mencatat `timestamp_received`, menggabungkan status global, dan menyimpan `*_batches.csv` serta `*_summary.csv` menggunakan Pandas.

---

## 5. Struktur Direktori Aktual

```text
air-quality-edge-mqtt/
├── README.md
├── requirements.txt
├── Dockerfile
├── docker-compose.yml
├── .gitignore
├── .env.example
├── config/
│   └── mosquitto/
│       └── mosquitto.conf                  # Konfigurasi Mosquitto (:1883, allow_anonymous true)
├── src/
│   ├── common/
│   │   ├── config.py                       # Skema topik, batas fisik, ambang U.S. EPA PM2.5/PM10
│   │   ├── mqtt_utils.py                   # connect_mqtt_with_retry() & auto-subscribe
│   │   └── processor.py                    # validate_reading, filter_outliers, classify_air_quality, process_window
│   ├── simulator/
│   │   ├── standalone_simulator.py         # Simulator 4 sensor (SENSOR_01..04), validasi lokal, opsi --mqtt
│   │   ├── sensor_simulator.py             # Simulator multi-thread skala beban untuk Docker
│   │   ├── mqtt_pubsub_test.py             # Pengujian smoke test pub/sub 4 topik sensor
│   │   └── mqtt_subscriber.py              # Subscriber verifikasi payload JSON
│   ├── edge/
│   │   └── edge_node.py                    # EdgeNodeWorker (partisi sensor, tumbling window 5s, alert)
│   ├── central/
│   │   └── central_server.py               # CentralServerWorker (dual-mode, deduplikasi, CSV Pandas)
│   └── evaluation/
│       ├── evaluate.py                     # Evaluasi & grafik skenario multi-beban Docker
│       └── evaluate_stage6.py              # Evaluasi statistik Mean ± Std (N=5) & dashboard 2x2
├── scripts/
│   ├── run_experiments.ps1                 # Otomatisasi benchmark multi-beban Docker (4, 20, 50 sensor)
│   └── run_stage6_benchmark.ps1            # Otomatisasi eksperimen berpasangan N=5 (SENSOR_01..04)
├── tests/
│   ├── test_processor.py
│   ├── test_standalone_simulator.py
│   ├── test_edge_worker.py
│   ├── test_central_server.py
│   ├── test_evaluation.py
│   └── test_stage6_evaluation.py
├── docs/
│   ├── TECHNICAL_REPORT.md
│   ├── FINAL_DOCUMENTATION.md
│   ├── PROPOSAL_BAGIAN_C.md
│   ├── Proposal_Bagian_C.docx
│   └── Proposal_Bagian_C_Revised.docx
└── data/
    ├── raw_logs/                           # Output log CSV mentah (diabaikan git, .gitkeep dipertahankan)
    └── results/                            # Output tabel CSV & grafik PNG (diabaikan git, .gitkeep dipertahankan)
```

---

## 6. Persyaratan Instalasi & Persiapan Awal

1. **Prasyarat**:
   - Python **3.12+** dan `pip`
   - **Docker Desktop** & **Docker Compose v2** (pastikan *Docker Engine* berjalan)
2. **Instalasi Dependensi Python** (PowerShell di direktori root proyek):
   ```powershell
   python -m venv .venv
   .\.venv\Scripts\Activate.ps1
   pip install -r requirements.txt
   ```
   *(Jika PowerShell memblokir aktivasi `.venv`, jalankan `Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass` terlebih dahulu. Anda juga dapat menyalin `.env.example` menjadi `.env` bila ingin menyesuaikan parameter Docker Compose).*

---

## 7. Cara Menjalankan Sistem, Pengujian, dan Evaluasi

### A. Menjalankan Unit Test (15 Pengujian)
```powershell
python -m unittest discover -s tests -v
```

### B. Menjalankan Docker dan MQTT Broker (Mosquitto)
```powershell
docker compose up -d mosquitto
docker compose ps mosquitto
```
*(Untuk menghentikan broker dan menghapus kontainer sementara: `docker compose down`.)*

### C. Menjalankan Simulator & Uji Pub/Sub MQTT
1. **Simulator Lokal Tanpa MQTT (validasi & logging)**:
   ```powershell
   python -m src.simulator.standalone_simulator --interval 1.0 --cycles 5
   ```
2. **Smoke Test Publish–Subscribe (pastikan Mosquitto sudah aktif)**:
   ```powershell
   python -m src.simulator.mqtt_pubsub_test
   ```

### D. Menjalankan Simulasi Lengkap (Mode Distributed vs Centralized)
- **Via Docker Compose Profiles (`sensor_simulator.py`)**:
  ```powershell
  # Mode Distributed Edge (Mosquitto + Simulator + Edge Node 1 & 2 + Central Distributed)
  docker compose --profile distributed build
  docker compose --profile distributed up -d
  # ... setelah selesai:
  docker compose --profile distributed down

  # Mode Centralized Baseline (Mosquitto + Simulator + Central Centralized)
  docker compose --profile centralized up -d
  # ... setelah selesai:
  docker compose --profile centralized down
  ```
- **Menjalankan Eksperimen Terkontrol $N = 5$ Replikasi (`SENSOR_01..04`)**:
  ```powershell
  powershell -ExecutionPolicy Bypass -File .\scripts\run_stage6_benchmark.ps1
  ```
  *(Catatan: Jika menjalankan di komputer lain, sesuaikan variabel `$RootDir` di `scripts/run_stage6_benchmark.ps1` ke lokasi folder hasil `git clone` Anda).*
- **Menjalankan Benchmark Multi-Beban Docker (4, 20, dan 50 Sensor)**:
  ```powershell
  powershell -ExecutionPolicy Bypass -File .\scripts\run_experiments.ps1
  ```

### E. Menjalankan Skrip Evaluasi & Pembuatan Grafik
```powershell
# Evaluasi eksperimen berpasangan N=5 (menghasilkan stage6_*.csv & stage6_*.png)
python -m src.evaluation.evaluate_stage6

# Evaluasi multi-beban Docker (menghasilkan comparison_table.csv & chart_*.png)
python -m src.evaluation.evaluate
```

---

## 8. Lokasi Output, Dokumentasi, dan Keterbatasan

- **Output Log & Grafik**:
  - `data/raw_logs/` menyimpan berkas `*_batches.csv`, `*_summary.csv`, dan log simulator (dikecualikan dari Git melalui `.gitignore`).
  - `data/results/` menyimpan `stage6_replications.csv`, `stage6_summary_stats.csv`, `comparison_table.csv`, serta grafik `*.png` (dikecualikan dari Git melalui `.gitignore`; seluruh grafik dapat direproduksi dengan skrip evaluasi).
- **Dokumentasi Penelitian**: Ringkasan hasil pengujian, diagram arsitektur, dan naskah proposal tersedia pada folder `docs/` (`TECHNICAL_REPORT.md`, `FINAL_DOCUMENTATION.md`, `PROPOSAL_BAGIAN_C.md`, dan `Proposal_Bagian_C_Revised.docx`).
- **Keterbatasan Sistem**:
  1. Menggunakan sensor virtual dengan pembangkitan data sintetis, belum diuji pada sensor fisik maupun perangkat Edge *hardware* (seperti Raspberry Pi/ESP32).
  2. Seluruh komponen berjalan pada satu laptop yang berbagi CPU, memori, dan jaringan *loopback*/bridge lokal, sehingga efisiensi bandwidth diukur melalui reduksi jumlah pesan dan ukuran payload, bukan pengukuran tautan WAN nyata.
