# Dokumentasi Final Sistem & Materi Proposal/Presentasi
**Judul Penelitian**: Simulasi Sistem Pemantauan Kualitas Udara Berbasis Internet of Things dengan Arsitektur Edge Computing Terdistribusi Menggunakan MQTT  
**Mata Kuliah**: Komputasi Paralel Terdistribusi

---

## 1. Diagram Arsitektur Final (Implementasi Aktual)

Sistem mengimplementasikan arsitektur **Dual-Mode** yang dapat dijalankan dalam mode **Distributed Edge** maupun **Centralized Baseline** di atas simulator sensor dan MQTT Broker (`aq-mosquitto`) yang identik.

```mermaid
flowchart LR
    subgraph SIM["Layer Sensor (IoT Simulator)"]
        S1["SENSOR_01 (zone1)"]
        S2["SENSOR_02 (zone1)"]
        S3["SENSOR_03 (zone2)"]
        S4["SENSOR_04 (zone2)"]
    end

    BROKER["Eclipse Mosquitto 2.0\nPort 1883 | QoS 1"]

    subgraph EDGE["Layer Distributed Edge (Proses Paralel Independen)"]
        E1["Edge Node 1 (edge_node_1)\nValidasi + Filter IQR + Agregasi 5s + AQI"]
        E2["Edge Node 2 (edge_node_2)\nValidasi + Filter IQR + Agregasi 5s + AQI"]
    end

    subgraph CENTRAL["Layer Central Server & Evaluasi"]
        CS["CentralServerWorker\nDeduplikasi + Global Merge + Pandas CSV"]
        EVAL["Offline Evaluator\nevaluate_stage6.py & evaluate.py"]
        OUT["data/raw_logs/*.csv\ndata/results/*.png"]
    end

    S1 -->|"airquality/raw/zone1/SENSOR_01"| BROKER
    S2 -->|"airquality/raw/zone1/SENSOR_02"| BROKER
    S3 -->|"airquality/raw/zone2/SENSOR_03"| BROKER
    S4 -->|"airquality/raw/zone2/SENSOR_04"| BROKER

    BROKER -->|"Mode Distributed: zone1"| E1
    BROKER -->|"Mode Distributed: zone2"| E2

    E1 -->|"airquality/edge/edge_node_1/summary & alert"| BROKER
    E2 -->|"airquality/edge/edge_node_2/summary & alert"| BROKER

    BROKER -->|"Mode Distributed: edge/+/summary & alert"| CS
    BROKER -.->|"Mode Centralized: airquality/raw/#"| CS

    CS --> OUT
    OUT --> EVAL
```

---

## 2. Flowchart Proses Sistem (End-to-End)

```mermaid
flowchart TD
    START(["Mulai Siklus Simulator"]) --> GEN["generate_sensor_reading\npm25, pm10, temperature, humidity, timestamp"]
    GEN --> VAL_SIM{"validate_sensor_payload\nLolos batas fisik & PM10 >= PM2.5?"}
    VAL_SIM -- "Tidak" --> LOG_ERR["Log ERROR & Abaikan"]
    VAL_SIM -- "Ya" --> PUB_RAW["Publish JSON via MQTT QoS 1\nairquality/raw/zone/sensor_id"]

    PUB_RAW --> MODE{"Mode Eksekusi?"}

    MODE -- "Distributed Edge" --> EDGE_RX["EdgeNodeWorker.on_message\nCek assigned_sensors & simpan ke buffer Lock"]
    EDGE_RX --> EDGE_WIN{"Tumbling Window\n5.0 detik tercapai?"}
    EDGE_WIN -- "Belum" --> EDGE_RX
    EDGE_WIN -- "Ya" --> EDGE_PROC["process_window\nValidasi -> Filter IQR 1.5x -> Mean/Min/Max -> AQI EPA"]
    EDGE_PROC --> EDGE_PUB["Publish Summary\nairquality/edge/edge_id/summary"]
    EDGE_PUB --> CRIT{"aqi_status Tidak Sehat\natau Berbahaya?"}
    CRIT -- "Ya" --> ALERT_PUB["Publish Alert\nairquality/edge/edge_id/alert"]
    CRIT -- "Tidak" --> CEN_RX
    ALERT_PUB --> CEN_RX["CentralServerWorker.on_message\nCatat timestamp_received"]
    CEN_RX --> DEDUP{"batch_id sudah ada\ndi _seen_batch_keys?"}
    DEDUP -- "Ya" --> DROP_DUP["Tolak Duplikat\nduplicates_dropped += 1"]
    DEDUP -- "Tidak" --> MERGE["Identifikasi edge_node_id\n_update_global_state"]

    MODE -- "Centralized Baseline" --> CEN_BUF["CentralServerWorker.on_message\nBuffer seluruh data mentah per zone_id"]
    CEN_BUF --> CEN_WIN{"Tumbling Window\n5.0 detik tercapai?"}
    CEN_WIN -- "Belum" --> CEN_BUF
    CEN_WIN -- "Ya" --> CEN_PROC["process_window terpusat\nValidasi -> Filter IQR -> Agregasi -> AQI"]
    CEN_PROC --> MERGE

    MERGE --> SAVE_CSV["save_logs via Pandas\n*_batches.csv & *_summary.csv"]
    SAVE_CSV --> STOP(["Evaluasi Offline & Grafik Matplotlib"])
```

---

## 3. Diagram Komunikasi MQTT

```mermaid
sequenceDiagram
    participant S12 as "SENSOR_01 & SENSOR_02 (zone1)"
    participant S34 as "SENSOR_03 & SENSOR_04 (zone2)"
    participant B as "Mosquitto Broker (:1883)"
    participant E1 as "Edge Node 1 (edge_node_1)"
    participant E2 as "Edge Node 2 (edge_node_2)"
    participant C as "Central Server (distributed)"

    E1->>B: SUBSCRIBE airquality/raw/zone1/SENSOR_01..02 (QoS 1)
    E2->>B: SUBSCRIBE airquality/raw/zone2/SENSOR_03..04 (QoS 1)
    C->>B: SUBSCRIBE airquality/edge/+/summary & alert (QoS 1)

    par Pengiriman Data Mentah Paralel
        S12->>B: PUBLISH airquality/raw/zone1/SENSOR_01..02 (JSON)
        B-->>E1: DELIVER pesan zone1
    and
        S34->>B: PUBLISH airquality/raw/zone2/SENSOR_03..04 (JSON)
        B-->>E2: DELIVER pesan zone2
    end

    Note over E1,E2: Tumbling Window 5.0 detik (Validasi, Filter IQR, Agregasi, AQI)

    E1->>B: PUBLISH airquality/edge/edge_node_1/summary (batch_id, stats, proc_time_ms)
    B-->>C: DELIVER summary edge_node_1

    E2->>B: PUBLISH airquality/edge/edge_node_2/summary (batch_id, stats, proc_time_ms)
    E2->>B: PUBLISH airquality/edge/edge_node_2/alert (jika Tidak Sehat/Berbahaya)
    B-->>C: DELIVER summary & alert edge_node_2

    Note over C: Cek duplikasi batch_id -> Merge status global -> Simpan CSV Pandas
```

---

## 4. Diagram Pembagian Tugas Antar-Edge Node

```mermaid
flowchart TD
    SRC["Aliran Data Sensor IoT\n4 Sensor Virtual (SENSOR_01..SENSOR_04)"] --> P1["Partisi Zona 1\nSENSOR_01 & SENSOR_02"]
    SRC --> P2["Partisi Zona 2\nSENSOR_03 & SENSOR_04"]

    P1 --> N1["Edge Node 1 (Proses OS / Container Terpisah)\nedge_id=edge_node_1 | --sensors SENSOR_01,SENSOR_02"]
    P2 --> N2["Edge Node 2 (Proses OS / Container Terpisah)\nedge_id=edge_node_2 | --sensors SENSOR_03,SENSOR_04"]

    N1 --> T1["Tugas Independen:\n1. Filter sensor_id milik zone1\n2. Validasi skema & batas fisik\n3. Filter outlier IQR & agregasi 5s\n4. Klasifikasi AQI (U.S. EPA)\n5. Kirim ringkasan ke Central"]
    N2 --> T2["Tugas Independen:\n1. Filter sensor_id milik zone2\n2. Validasi skema & batas fisik\n3. Filter outlier IQR & agregasi 5s\n4. Klasifikasi AQI & Alert kritis\n5. Kirim ringkasan ke Central"]

    T1 --> ISO["Isolasi Kegagalan (Terverifikasi):\nJika Edge Node 1 dihentikan,\nEdge Node 2 & Central tetap berjalan normal"]
    T2 --> ISO
```

---

## 5. Dokumentasi Struktur Program Aktual

```text
air-quality-edge-mqtt/
├── config/mosquitto/mosquitto.conf     # Konfigurasi broker (listener 1883, allow_anonymous true, log stdout)
├── data/
│   ├── raw_logs/                       # Log simulasi lokal & hasil CSV (*_batches.csv, *_summary.csv)
│   └── results/                        # comparison_table.csv, stage6_*.csv, dan grafik PNG 300 DPI
├── docs/
│   ├── TECHNICAL_REPORT.md             # Laporan teknis & tabel hasil multi-beban + Tahap 6
│   └── FINAL_DOCUMENTATION.md          # Dokumen terpadu Tahap 7 (diagram, struktur, materi proposal/slide)
├── scripts/
│   ├── run_experiments.ps1             # Benchmark Docker multi-beban (low/medium/high)
│   └── run_stage6_benchmark.ps1        # Benchmark berpasangan N=5 replikasi (SENSOR_01..04)
├── src/
│   ├── common/
│   │   ├── config.py                   # Konstanta topik MQTT, batas fisik, ambang AQI PM2.5 & PM10 (U.S. EPA)
│   │   ├── mqtt_utils.py               # Helper connect_mqtt_with_retry() dengan auto-subscribe saat reconnect
│   │   └── processor.py                # validate_reading(), filter_outliers(), classify_air_quality(), process_window()
│   ├── simulator/
│   │   ├── standalone_simulator.py     # Simulator SENSOR_01..04 (validasi lokal, logging, opsi --mqtt)
│   │   ├── sensor_simulator.py         # Simulator multi-thread skala besar untuk benchmark Docker
│   │   ├── mqtt_pubsub_test.py         # Smoke test pub/sub 4 topik sensor
│   │   └── mqtt_subscriber.py          # Subscriber verifikasi payload JSON
│   ├── edge/
│   │   └── edge_node.py                # EdgeNodeWorker (partisi sensor, buffer thread-safe, window 5s, alert)
│   ├── central/
│   │   └── central_server.py           # CentralServerWorker (dual-mode, deduplikasi batch_id, Pandas CSV, CPU util)
│   └── evaluation/
│       ├── evaluate.py                 # Evaluasi & grafik skenario multi-beban (low/medium/high)
│       └── evaluate_stage6.py          # Evaluasi statistik Mean ± Std (N=5) & 4 grafik termasuk dashboard 2x2
├── tests/
│   ├── test_processor.py               # Unit test validasi, IQR, klasifikasi, normalisasi skema
│   ├── test_standalone_simulator.py    # Unit test simulator SENSOR_01..04 & publish MQTT mock
│   ├── test_edge_worker.py             # Unit test buffering Edge Node & filter assigned_sensors
│   ├── test_central_server.py          # Unit test dual-mode & penolakan duplikat batch_id
│   ├── test_evaluation.py              # Unit test evaluator multi-beban
│   └── test_stage6_evaluation.py       # Unit test evaluator statistik Tahap 6 (4 grafik)
├── Dockerfile                          # Base image python:3.12-slim untuk node Python
├── docker-compose.yml                  # Orkestrasi mosquitto, simulator, edge-node-1/2, central-server
├── requirements.txt                    # paho-mqtt, numpy, pandas, matplotlib, psutil
└── .env.example                        # Template konfigurasi environment
```

---

## 6. Grafik Perbandingan & Penjelasan Hasil Eksperimen Secara Objektif

### A. Hasil Eksperimen Terkontrol ($N=5$ Replikasi, `SENSOR_01..SENSOR_04`, 1.000 Pesan/Run)
Grafik tersedia pada `data/results/stage6_summary_dashboard.png` serta 3 grafik terpisah (`stage6_chart_1_latency_processing.png`, `stage6_chart_2_throughput_cpu.png`, `stage6_chart_3_data_reduction.png`):

- **Kesetaraan Input**: Kedua arsitektur memproses tepat `1000.0 ± 0.0` pesan (`212.491,0 ± 16,55` byte), dengan *throughput* sistem yang identik (`43,460 ± 0,0100` msg/s pada Centralized vs `43,456 ± 0,0152` msg/s pada Distributed).
- **Reduksi Data ke Central Server**: Mode Distributed menurunkan jumlah pesan masuk ke Central dari `1000.0` menjadi `8.0 ± 0.0` pesan (**reduksi `99,20%`**) dan volume data dari `212.491,0 B` menjadi `6.326,8 ± 3,77 B` (**reduksi `97,02%`**).
- **Efisiensi Komputasi & CPU Central Server**: Waktu pemrosesan per jendela di Central turun dari `1,9693 ± 0,8226 ms` menjadi `0,0250 ± 0,0043 ms` (**~78,8× lebih ringan**), sementara utilisasi CPU Central Server turun dari `1,658 ± 0,2184 %` (`0,3812 s`) menjadi `0,228 ± 0,0383 %` (`0,0531 s`) atau **hemat `86,2%`**.
- **End-to-End Latency**: `avg_last_raw_latency_ms` turun dari `1187,3640 ± 76,1319 ms` menjadi `984,5926 ± 65,0556 ms` (**17,1% lebih rendah**).

### B. Hasil Benchmark Skalabilitas Multi-Beban (Docker Compose: 4, 20, dan 50 Sensor)
Grafik tersedia pada `chart_1_data_reduction.png`, `chart_2_processing_cpu.png`, dan `chart_3_latency_throughput.png`:
- Saat beban dinaikkan dari **Low** (4 sensor, 160 pesan) ke **High** (50 sensor, ~19.750 pesan / ~3,8 MB), beban pesan ke Central Server pada mode Distributed tetap konstan (`10` pesan per 20s), menghasilkan **reduksi pesan `99,95%`**, **reduksi byte `99,84%`**, dan **penghematan CPU time Central `99,0%`** (`4,00 s` $\rightarrow$ `0,04 s`).

### C. Evaluasi Objektif: *Trade-off* dan Keterbatasan Penelitian
1. **Overhead Multi-Hop pada `win_end_latency`**: Waktu transfer setelah jendela ditutup hingga selesai di Central (`avg_win_end_latency_ms`) lebih tinggi pada mode Distributed (`18,06 ± 3,40 ms` vs `3,11 ± 1,67 ms` pada $N=5$) karena adanya *extra hop* melalui broker MQTT (`Edge -> Mosquitto -> Central`).
2. **Pergeseran, Bukan Penghapusan Komputasi**: Beban pemrosesan tidak hilang melainkan berpindah secara paralel ke Edge Node (`avg_edge_proc_ms = 6,10 ± 1,50 ms` pada $N=5$ dan `11,63 ms` pada High Load).
3. **Batasan Lingkungan Simulasi Satu Laptop**: Seluruh proses dan container berbagi CPU serta *loopback network* pada satu laptop. Oleh karena itu, penghematan bandwidth WAN diukur melalui reduksi jumlah pesan dan byte (*payload reduction*), bukan melalui keterbatasan fisik jalur internet nirkabel.

---

## 7. Materi Teknis untuk Proposal & Presentasi

### A. Ringkasan Naskah Proposal (Siap Pakai)
- **Rumusan Masalah**: Pengiriman seluruh data mentah dari banyak sensor kualitas udara ke server pusat meningkatkan volume lalu lintas jaringan serta beban validasi, filtering, dan agregasi pada server pusat.
- **Solusi yang Diusulkan**: Arsitektur *Distributed Edge Computing* berbasis protokol MQTT (publish–subscribe) dengan dua Edge Node paralel independen (`edge_node_1` untuk `SENSOR_01..02` di Zona 1 dan `edge_node_2` untuk `SENSOR_03..04` di Zona 2) yang melakukan validasi batas fisik, penyaringan outlier IQR, agregasi *tumbling window* 5 detik, dan klasifikasi AQI (referensi U.S. EPA) sebelum meneruskan ringkasan dan peringatan ke Central Server.
- **Metode Evaluasi**: Eksperimen komparatif terkontrol terhadap arsitektur *Centralized Baseline* menggunakan algoritma pemrosesan bersama (`src/common/processor.py`), 5 replikasi berpasangan dengan *seed* dan input identik (1.000 pesan/run), uji skalabilitas 4–50 sensor di Docker Compose, serta uji *fault isolation*.

### B. Kerangka Slide Presentasi (9 Slide)
1. **Slide 1 — Judul & Identitas Kelompok**: Judul penelitian, anggota (3 mahasiswa), mata kuliah Komputasi Paralel Terdistribusi.
2. **Slide 2 — Latar Belakang & Masalah**: Ilustrasi bottleneck arsitektur terpusat saat jumlah sensor IoT bertambah.
3. **Slide 3 — Arsitektur Sistem Dual-Mode**: Gunakan **Diagram Arsitektur Final** (Bagian 1) + jelaskan peran `SENSOR_01..04`, Mosquitto, Edge 1 & 2, dan Central Server.
4. **Slide 4 — Mekanisme Komunikasi MQTT & Pembagian Tugas**: Gunakan **Diagram Komunikasi MQTT** & **Diagram Pembagian Tugas** (Bagian 3 & 4), tunjukkan topik `airquality/raw/...` vs `airquality/edge/...`.
5. **Slide 5 — Alur Pemrosesan di Edge vs Central**: Gunakan **Flowchart Proses Sistem** (Bagian 2), jelaskan validasi, filter IQR $1.5\times$, tumbling window 5s, klasifikasi AQI U.S. EPA, serta deduplikasi `batch_id` di Central.
6. **Slide 6 — Penerapan Konsep Komputasi Paralel & Terdistribusi**: Jelaskan SPMD, *data sharding*, *message passing* tanpa *shared memory*, *pipeline parallelism*, dan bukti *fault isolation* (`edge-node-1` berhenti, `edge-node-2` tetap berjalan).
7. **Slide 7 — Skenario Eksperimen Adil**: Jelaskan parameter kontrol ($N=5$ replikasi, 1.000 pesan/run, seed identik) dan uji skalabilitas multi-beban (4, 20, 50 sensor).
8. **Slide 8 — Hasil Eksperimen & Analisis Grafik**: Tampilkan gambar `data/results/stage6_summary_dashboard.png` (dan `chart_1_data_reduction.png`), soroti angka reduksi pesan `99,20%`, reduksi byte `97,02%`, dan penghematan CPU Central `86,2%` (hingga `99,0%` pada beban tinggi).
9. **Slide 9 — Kesimpulan & *Trade-off***: Rangkum temuan utama secara objektif beserta keterbatasan simulasi satu perangkat dan rencana pengembangan ke depan (multi-broker / hardware nyata).
