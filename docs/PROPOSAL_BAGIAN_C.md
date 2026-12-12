# BAGIAN C — METODOLOGI, ARSITEKTUR SISTEM, DAN EVALUASI PROTOTIPE AWAL

> **Catatan Konteks Proposal**: Bagian C ini disusun untuk proposal penelitian kelompok pada mata kuliah *Distributed and Parallel Computing* dengan topik **"Pemantauan Kualitas Udara Berbasis Internet of Things dan Edge Computing Terdistribusi"**. Prototipe awal sistem telah selesai dibangun dan melewati pengujian pendahuluan; oleh karena itu, naskah memisahkan secara tegas antara rancangan serta metode yang telah diimplementasikan (C.1–C.3), hasil pengujian awal prototipe yang sudah diperoleh secara empiris (C.4), dan manfaat serta rencana pengembangan lanjutan yang masih diharapkan (C.5).

---

## C.1 Arsitektur Sistem

### C.1.1 Gambaran Umum Sistem
Sistem yang diusulkan dan telah diimplementasikan pada tahap prototipe awal mengadopsi arsitektur *dual-mode* guna memungkinkan evaluasi komparatif yang setara antara dua paradigma pemrosesan data *Internet of Things* (IoT), yaitu **Centralized Processing** dan **Distributed Edge Processing**. Pada mode *Centralized Processing*, seluruh data mentah dari sensor dikirimkan langsung melalui *broker* pesan menuju server pusat untuk divalidasi, disaring, diagregasi, dan diklasifikasikan. Sebaliknya, pada mode *Distributed Edge Processing*, beban pra-pemrosesan tersebut didistribusikan ke dua *Edge Node* independen berdasarkan partisi zona sebelum ringkasan hasil dikirimkan ke server pusat. Pendekatan *dual-mode* ini memastikan bahwa kedua arsitektur diuji di atas generator data, protokol komunikasi, dan fungsi algoritma pemrosesan yang identik.

*[Saran Penempatan **Gambar C.1**: Diagram Arsitektur Sistem Dual-Mode IoT–Edge–Central (dapat diambil dari diagram bagian 1 pada `docs/FINAL_DOCUMENTATION.md`).]*  
**Judul Gambar C.1**: Arsitektur Sistem Pemantauan Kualitas Udara Berbasis IoT dan Edge Computing Terdistribusi (*Dual-Mode*).  
**Keterangan Gambar C.1**: Menunjukkan alur data dari empat sensor virtual (`SENSOR_01`–`SENSOR_04`) melalui broker Eclipse Mosquitto menuju `Edge Node 1` dan `Edge Node 2` pada mode *Distributed*, serta jalur langsung menuju *Central Server* pada mode *Centralized*, hingga penyimpanan CSV dan evaluasi luring.

### C.1.2 Komponen Utama Sistem
Prototipe sistem terdiri atas lima komponen fungsional yang berjalan sebagai proses terisolasi tanpa memori bersama (*no shared memory*):

1. **Sensor Simulator**: Bertugas membangkitkan aliran data kualitas udara sintetis secara periodik yang mencakup parameter konsentrasi partikulat halus ($\text{PM}_{2.5}$), partikulat kasar ($\text{PM}_{10}$), suhu udara (*temperature*), dan kelembapan relatif (*humidity*) beserta penanda waktu (*timestamp*). Dalam prototipe terdapat dua modul simulator sesuai kebutuhan uji, yakni `standalone_simulator.py` untuk empat sensor standar (`SENSOR_01` sampai `SENSOR_04`) pada pengujian replikasi berpasangan, dan `sensor_simulator.py` yang mendukung pembangkitan banyak sensor virtual secara *multi-thread* dalam kontainer Docker untuk uji skalabilitas beban.
2. **MQTT Broker**: Menggunakan **Eclipse Mosquitto 2.0** yang dijalankan dalam kontainer Docker pada port `1883` dengan jaminan pengiriman **MQTT QoS 1** (*At Least Once*). Broker berperan sebagai perantara komunikasi asinkron berbasis pola *publish–subscribe* yang memisahkan pengirim dan penerima pesan secara ruang dan waktu.
3. **Distributed Edge Nodes**: Terdiri atas dua node independen (`edge_node_1` dan `edge_node_2`) yang masing-masing dieksekusi pada proses sistem operasi atau kontainer terpisah. Kedua node menjalankan basis kode yang sama (*Single Program, Multiple Data* / SPMD) namun dikonfigurasi menangani partisi sensor yang berbeda untuk melakukan validasi, penyaringan *outlier*, agregasi berbasis jendela waktu, serta klasifikasi tingkat kualitas udara.
4. **Central Server**: Berfungsi sebagai titik pengumpul akhir. Pada mode *Distributed*, Central Server menerima ringkasan periodik dan peringatan kritis dari seluruh Edge Node, mengidentifikasi asal node (`edge_node_id`), mencegah duplikasi pesan, menggabungkan status kualitas udara lintas zona, dan menyimpan hasil ke berkas *Comma-Separated Values* (CSV). Pada mode *Centralized*, Central Server menerima seluruh aliran data mentah sensor secara langsung dan mengeksekusi alur pemrosesan per zona secara terpusat.
5. **Evaluator Offline**: Terdiri atas skrip analisis statistik (`evaluate_stage6.py` dan `evaluate.py`) yang membaca berkas CSV hasil pencatatan Central Server setelah pengujian selesai, menghitung metrik kinerja (*data reduction*, latensi, waktu pemrosesan, *throughput*, dan utilisasi CPU), serta menghasilkan grafik perbandingan.

### C.1.3 Hubungan Komunikasi MQTT dan Pembagian Beban Kerja
Seluruh pertukaran data antar-komponen dilakukan melalui mekanisme *message passing* asinkron di atas protokol MQTT dengan struktur topik hierarkis berbasis zona dan identitas node, sebagaimana dirangkum pada **Tabel C.1**.

*[Saran Penempatan **Gambar C.2**: Diagram Urutan Komunikasi MQTT / Sequence Diagram (diambil dari bagian 3 pada `docs/FINAL_DOCUMENTATION.md`).]*  
**Judul Gambar C.2**: Diagram Komunikasi *Publish–Subscribe* MQTT Antar-Komponen Sistem.  
**Keterangan Gambar C.2**: Memperlihatkan proses langganan (*subscribe*) oleh Edge Node dan Central Server, pengiriman data mentah paralel dari kedua zona sensor melalui broker Mosquitto port `1883` dengan `QoS 1`, serta pengiriman ringkasan dan peringatan dari Edge Node ke Central Server.

**Tabel C.1** Pemetaan Pembagian Sensor, Zona, dan Topik MQTT pada Prototipe

| Entitas / Komponen | Tanggung Jawab Sensor | Zona | Topik MQTT Langganan (*Subscribe*) | Topik MQTT Publikasi (*Publish*) |
|---|---|---|---|---|
| **Sensor Zona 1** | `SENSOR_01`, `SENSOR_02` | `zone1` | — | `airquality/raw/zone1/SENSOR_01..02` |
| **Sensor Zona 2** | `SENSOR_03`, `SENSOR_04` | `zone2` | — | `airquality/raw/zone2/SENSOR_03..04` |
| **Edge Node 1 (`edge_node_1`)** | `SENSOR_01`, `SENSOR_02` | `zone1` | `airquality/raw/zone1/SENSOR_01..02` | `airquality/edge/edge_node_1/summary` dan `.../alert` |
| **Edge Node 2 (`edge_node_2`)** | `SENSOR_03`, `SENSOR_04` | `zone2` | `airquality/raw/zone2/SENSOR_03..04` | `airquality/edge/edge_node_2/summary` dan `.../alert` |
| **Central Server (`distributed`)** | Agregasi lintas zona | Global | `airquality/edge/+/summary` dan `.../alert` | — (disimpan ke CSV) |
| **Central Server (`centralized`)** | Seluruh sensor | Global | `airquality/raw/#` | — (disimpan ke CSV) |

Pembagian beban kerja pada mode *Distributed Edge* menerapkan konsep komputasi terdistribusi dan komputasi paralel secara bersamaan. Pemrosesan terdistribusi diwujudkan melalui pemisahan proses independen tanpa memori bersama dan partisi data spasial (*data sharding*), di mana Edge Node 1 hanya memproses data Zona 1 dan Edge Node 2 hanya memproses data Zona 2. Sementara itu, komputasi paralel diwujudkan melalui eksekusi serentak kedua Edge Node pada partisi data berbeda (model SPMD) serta tumpang tindih eksekusi lintas tahapan (*pipeline parallelism*) antara pembangkitan data oleh simulator, pemrosesan jendela di Edge Node, dan penggabungan hasil di Central Server.

---

## C.2 Alur Penelitian dan Mekanisme Sistem

Alur kerja sistem dari pembangkitan data hingga evaluasi hasil eksperimen dirancang secara berurutan ke dalam sebelas tahapan mekanisme kerja sebagai berikut:

1. **Inisialisasi Sistem**: Broker Eclipse Mosquitto diaktifkan terlebih dahulu pada kontainer Docker port `1883`. Selanjutnya, layanan penerima (Edge Node dan Central Server pada mode *Distributed*, atau Central Server saja pada mode *Centralized*) terhubung ke broker dan mendaftarkan langganan topik MQTT sebelum simulator mulai mengirimkan data. Setelah koneksi *handshake* MQTT selesai, penghitung dasar waktu CPU (*baseline CPU time*) pada proses server direset agar pengukuran beban pemrosesan tidak tercampur dengan waktu inisialisasi awal.
2. **Pembuatan Data Sensor Virtual**: Simulator membangkitkan nilai $\text{PM}_{2.5}$, $\text{PM}_{10}$, suhu, dan kelembapan secara berkala dengan profil gelombang berbeda pada tiap sensor (`SENSOR_01`–`SENSOR_04`) menggunakan pembangkit bilangan acak dengan *seed* tetap sehingga urutan data dapat direproduksi ulang secara identik pada pengujian berpasangan. Setiap rekaman dilengkapi `sensor_id`, `zone_id`, nomor urut `seq`, `timestamp` berformat ISO-8601, dan penanda waktu resolusi nanodetik (`ts_created_ns`).
3. **Pengiriman Data melalui MQTT**: Data yang telah terbentuk diserialisasi ke format JSON ringkas dan dikirimkan (*publish*) ke broker Mosquitto melalui topik zona dan sensor terkait dengan tingkat jaminan `QoS 1`.
4. **Penerimaan Data pada Masing-Masing Mode**: Pada mode *Distributed*, callback penerima pada masing-masing Edge Node memeriksa kecocokan `sensor_id` terhadap daftar `assigned_sensors` dan memasukkan payload ke dalam *buffer* lokal yang dilindungi *mutex lock* (`threading.Lock`). Pada mode *Centralized*, Central Server menerima seluruh data mentah dari semua topik sensor dan mengelompokkannya ke dalam *buffer* per `zone_id`.
5. **Validasi Data**: Pada setiap akhir siklus jendela waktu, fungsi `validate_reading()` memeriksa kelengkapan seluruh field wajib, memastikan nilai bertipe numerik terhingga (*finite*), dan mengecek kesesuaian nilai terhadap batas fisik wajar (`pm25`: `0–1000`, `pm10`: `0–1500`, `temp`: `-10–60` °C, `humidity`: `0–100` %). Rekaman yang tidak memenuhi syarat dikeluarkan dan dicatat sebagai `invalid_count`.
6. **Filter Outlier**: Data yang lolos validasi fisik disaring lebih lanjut oleh fungsi `filter_outliers()` menggunakan metode *Interquartile Range* (IQR) dengan pengali `1,5` pada parameter `pm25` dan `pm10` apabila jumlah sampel dalam jendela sekurang-kurangnya empat rekaman. Sampel di luar rentang $[Q_1 - 1{,}5 \times \text{IQR},\ Q_3 + 1{,}5 \times \text{IQR}]$ dibuang sebagai *outlier* (`outlier_count`).
7. **Agregasi dalam Tumbling Window**: Data bersih dalam satu jendela waktu tetap selama **5,0 detik** (*tumbling window*) diagregasi menggunakan pustaka NumPy untuk menghitung nilai rata-rata (`avg_pm25`, `avg_pm10`, `avg_temp`, `avg_humidity`), nilai minimum dan maksimum `pm25`, total sampel masuk (`raw_count`), jumlah data valid (`valid_count`), jumlah data terbuang (`dropped_count`), serta durasi komputasi murni (`proc_time_ms`).
8. **Klasifikasi Kualitas Udara**: Berdasarkan nilai rata-rata `avg_pm25` dan `avg_pm10`, fungsi `classify_air_quality()` menentukan kategori kondisi udara menjadi lima tingkatan—*Baik*, *Sedang*, *Tidak Sehat (Sensitif)*, *Tidak Sehat*, dan *Berbahaya*—mengacu pada ambang konsentrasi **U.S. EPA** (*United States Environmental Protection Agency*) dengan mengambil tingkat keparahan tertinggi di antara kedua polutan. Apabila Bagian B landasan teori turut mengulas Indeks Standar Pencemar Udara (ISPU), perlu ditegaskan bahwa implementasi klasifikasi pada prototipe ini menggunakan ambang konsentrasi U.S. EPA PM2.5 dan PM10 sebagai skala acuan yang berdiri sendiri dan tidak dinyatakan identik dengan skala ISPU. Jika status mencapai *Tidak Sehat* atau *Berbahaya*, Edge Node turut menerbitkan pesan peringatan ke topik `alert`.
9. **Pengiriman Ringkasan ke Central Server**: Pada mode *Distributed*, hasil agregasi dan klasifikasi satu jendela waktu dikirimkan dalam satu pesan JSON ringkas ke topik `airquality/edge/{edge_id}/summary`. Pada mode *Centralized*, tahap ini berlangsung secara internal di memori Central Server setelah pemrosesan zona selesai.
10. **Deduplikasi dan Penyimpanan Data**: Central Server mencatat waktu penerimaan (`timestamp_received` dan `ts_received_ns`) serta mengidentifikasi `edge_node_id`. Pada mode *Distributed*, sistem melakukan pencegahan duplikasi pesan menggunakan himpunan kunci unik `"{edge_node_id}:{batch_id}"` untuk mengantisipasi pengiriman ulang `QoS 1`. Status terakhir seluruh zona digabungkan (`_update_global_state`) guna memperoleh status kualitas udara global, lalu seluruh baris batch dan ringkasan eksperimen disimpan ke CSV menggunakan pustaka Pandas tanpa membebani jalur penerimaan waktu nyata.
11. **Evaluasi Hasil Eksperimen**: Skrip evaluator membaca berkas CSV dari seluruh skenario dan replikasi, menghitung rata-rata serta standar deviasi sampel, membandingkan rasio reduksi data, efisiensi pemrosesan, latensi, *throughput*, dan utilisasi CPU, serta memvisualisasikan hasilnya dengan Matplotlib.

*[Saran Penempatan **Gambar C.3**: Flowchart Proses Sistem End-to-End (diambil dari bagian 2 pada `docs/FINAL_DOCUMENTATION.md`).]*  
**Judul Gambar C.3**: Diagram Alir (*Flowchart*) Mekanisme Pemrosesan Data pada Mode *Distributed Edge* dan *Centralized*.  
**Keterangan Gambar C.3**: Menggambarkan alur berurutan mulai dari pembangkitan data simulator, percabangan mode eksekusi, tahapan validasi, filter IQR `1,5`, agregasi *tumbling window* 5 detik, klasifikasi AQI U.S. EPA, deduplikasi di Central Server, hingga penyimpanan CSV.

*[Saran Penempatan **Gambar C.4**: Diagram Pembagian Tugas Antar-Edge Node (diambil dari bagian 4 pada `docs/FINAL_DOCUMENTATION.md`).]*  
**Judul Gambar C.4**: Pembagian Tugas Pemrosesan Antar-Edge Node dan Isolasi Kegagalan Zona.  
**Keterangan Gambar C.4**: Memperlihatkan pemisahan beban sensor Zona 1 (`SENSOR_01`, `SENSOR_02`) ke `Edge Node 1` dan Zona 2 (`SENSOR_03`, `SENSOR_04`) ke `Edge Node 2` secara independen.

---

## C.3 Implementasi Prototipe

### C.3.1 Lingkungan dan Perangkat Lunak Implementasi
Prototipe dibangun dan diuji pada perangkat laptop bersistem operasi Windows dengan rincian perangkat lunak dan versi pustaka sebagaimana tercantum pada **Tabel C.2**.

**Tabel C.2** Spesifikasi Lingkungan Perangkat Lunak Prototipe

| Komponen / Pustaka | Versi Terpasang | Peran dalam Sistem |
|---|---|---|
| Python | `3.12.6` | Bahasa pemrograman utama seluruh modul |
| Docker & Docker Compose | `28.4.0` & `v2.39.4` | Kontainerisasi broker Mosquitto dan orkestrasi uji multi-beban |
| Eclipse Mosquitto | `2.0` (*Docker image*) | MQTT Broker (`listener 1883`, `allow_anonymous true`) |
| `paho-mqtt` | `2.2.0` | Pustaka komunikasi klien MQTT (`CallbackAPIVersion.VERSION2`) |
| `numpy` | `2.5.4` | Operasi array numerik, perhitungan persentil IQR, dan agregasi |
| `pandas` | `3.1.1` | Penyimpanan log eksperimen ke CSV dan pengolahan tabel hasil |
| `matplotlib` | `3.11.2` | Pembuatan grafik evaluasi komparatif resolusi 300 DPI |
| `psutil` | `7.2.2` | Pengukuran waktu CPU proses (*user + system*) dan memori RSS |

### C.3.2 Struktur Direktori dan Modul Program
Kode sumber disusun secara modular untuk memisahkan tanggung jawab konfigurasi, pemrosesan bersama, simulasi, node Edge, server pusat, skrip eksperimen, evaluasi, dan pengujian unit, seperti dirinci pada **Tabel C.3**.

**Tabel C.3** Struktur Direktori dan Fungsi Modul Program Aktual

| Direktori / Berkas | Fungsi Utama |
|---|---|
| `config/mosquitto/mosquitto.conf` | Konfigurasi listener port `1883`, akses lokal anonim, dan log ke `stdout` |
| `src/common/config.py` | Definisi prefiks topik MQTT, `PHYSICAL_BOUNDS`, dan ambang U.S. EPA PM2.5/PM10 |
| `src/common/mqtt_utils.py` | Utilitas koneksi MQTT (`connect_mqtt_with_retry`) dengan *auto-subscribe* saat *reconnect* |
| `src/common/processor.py` | Logika bersama `validate_reading()`, `filter_outliers()`, `classify_air_quality()`, dan `process_window()` |
| `src/simulator/standalone_simulator.py` | Simulator 4 sensor (`SENSOR_01`–`SENSOR_04`) dengan validasi lokal, logging, dan opsi `--mqtt` |
| `src/simulator/sensor_simulator.py` | Simulator *multi-thread* terparameterisasi untuk uji skalabilitas beban Docker dan injeksi anomali |
| `src/edge/edge_node.py` | Implementasi `EdgeNodeWorker` dengan partisi sensor, *buffer* terkunci, dan *tumbling window* 5s |
| `src/central/central_server.py` | Implementasi `CentralServerWorker` (*dual-mode*), deduplikasi `batch_id`, dan pencatat CSV |
| `src/evaluation/evaluate_stage6.py` & `evaluate.py` | Skrip agregasi statistik ($N=5$ dan multi-beban) serta pembangkit grafik Matplotlib |
| `scripts/run_stage6_benchmark.ps1` & `run_experiments.ps1` | Skrip PowerShell otomatisasi eksperimen berpasangan $N=5$ dan multi-beban Docker |
| `tests/` (6 berkas uji) | 15 pengujian unit untuk modul pemrosesan, simulator, Edge Node, Central Server, dan evaluator |
| `data/raw_logs/` & `data/results/` | Penyimpanan log CSV mentah per batch/ringkasan serta tabel dan grafik evaluasi |

### C.3.3 Implementasi Komunikasi MQTT dan Struktur Payload
Koneksi ke broker Mosquitto ditangani oleh satu fungsi bersama `connect_mqtt_with_retry()` pada `src/common/mqtt_utils.py`, sehingga seluruh klien (simulator, Edge Node, dan Central Server) memiliki mekanisme penyambungan ulang yang seragam apabila broker belum siap menerima koneksi. Perbedaan ukuran dan isi payload antara pesan mentah sensor dan pesan ringkasan hasil pemrosesan Edge Node ditunjukkan pada contoh JSON berikut.

Contoh payload **data mentah sensor** (`airquality/raw/zone1/SENSOR_01`):
```json
{
  "sensor_id": "SENSOR_01",
  "zone_id": "zone1",
  "seq": 1,
  "timestamp": "2026-12-12T10:31:15.633+07:00",
  "ts_created_ns": 1797046275633043200,
  "pm25": 13.82,
  "pm10": 17.82,
  "temperature": 29.81,
  "humidity": 66.24
}
```

Contoh payload **ringkasan Edge Node** (`airquality/edge/edge_node_1/summary`):
```json
{
  "batch_id": "643c5466-482b-43ec-9fd1-0d3cb040ae80",
  "edge_id": "edge_node_1",
  "node_pid": 17468,
  "zone_id": "zone1",
  "sensors_seen": ["SENSOR_01", "SENSOR_02"],
  "raw_count": 6,
  "valid_count": 6,
  "dropped_count": 0,
  "raw_bytes_in": 1266,
  "avg_pm25": 20.41,
  "avg_pm10": 29.19,
  "avg_temp": 31.19,
  "avg_humidity": 62.44,
  "aqi_status": "Sedang",
  "proc_time_ms": 19.2991,
  "timestamp_processed": "2026-12-12T10:26:10.529+07:00"
}
```

### C.3.4 Pemrosesan pada Edge Node dan Central Server (Mode Centralized vs Distributed)
Pada `src/edge/edge_node.py`, kelas `EdgeNodeWorker` memisahkan thread jaringan Paho-MQTT dengan thread pengatur jendela waktu. Saat jendela 5,0 detik berakhir, metode `flush_window()` menukar isi *buffer* secara atomik (*atomic buffer swap*) sebelum memanggil `process_window()` pada `src/common/processor.py`. Alur ringkas fungsi `process_window()` disajikan dalam *pseudocode* berikut:

```text
FUNCTION process_window(records, processor_id, zone_id, win_start_ns, win_end_ns):
    t_start <- perf_counter_ns()
    valid_records <- []
    FOR EACH rec IN records:
        norm <- normalize_temperature_field(rec)
        IF validate_reading(norm) == TRUE:
            APPEND norm TO valid_records
        ELSE:
            invalid_count <- invalid_count + 1

    clean_records, outlier_count <- filter_outliers_IQR(valid_records, factor=1.5)
    IF clean_records IS EMPTY:
        RETURN summary_with_status("NO_VALID_DATA")

    avg_pm25, min_pm25, max_pm25 <- numpy_stats(clean_records.pm25)
    avg_pm10, avg_temp, avg_hum  <- numpy_mean(clean_records.pm10, temp, humidity)
    aqi_status <- classify_air_quality_EPA(avg_pm25, avg_pm10)
    proc_ms <- (perf_counter_ns() - t_start) / 1_000_000
    RETURN summary_dict(...)
```

Pada `src/central/central_server.py`, kelas `CentralServerWorker` membedakan perilaku berdasarkan `SERVER_MODE`. Pada mode `distributed`, Central Server **tidak mengulang** `validate_reading()`, `filter_outliers()`, maupun `process_window()`; server hanya melakukan deduplikasi `batch_id`, mencatat `timestamp_received`, menghitung latensi, dan memperbarui status global. Sebaliknya, pada mode `centralized`, Central Server menampung seluruh data mentah per zona ke dalam `_zone_buffers` dan mengeksekusi fungsi `process_window()` yang sama setiap 5,0 detik melalui `flush_centralized_windows()`. Penggunaan satu fungsi pemrosesan bersama menjamin keadilan algoritma antar-mode.

### C.3.5 Pengujian Unit dan Fungsional Awal
Sebelum eksperimen komparatif dijalankan, keandalan logika perangkat lunak telah diverifikasi melalui **15 pengujian unit** pada enam berkas uji di direktori `tests/` (`test_processor.py`, `test_standalone_simulator.py`, `test_edge_worker.py`, `test_central_server.py`, `test_evaluation.py`, dan `test_stage6_evaluation.py`), yang seluruhnya dinyatakan lulus (`Ran 15 tests in 8.158s OK`). Selain itu, pengujian fungsional *publish–subscribe* (`mqtt_pubsub_test.py`) dan integrasi *end-to-end* dengan dua proses Edge Node independen (`pid` berbeda) telah memverifikasi pengiriman dan penerimaan pesan tanpa kehilangan paket maupun duplikasi.

---

## C.4 Skenario dan Evaluasi Eksperimen

### C.4.1 Tujuan dan Desain Skenario Eksperimen
Eksperimen pendahuluan dirancang untuk mengevaluasi secara kuantitatif perbedaan efisiensi komunikasi, beban komputasi pada Central Server, *throughput*, latensi, dan ketahanan terhadap kegagalan parsial antara arsitektur *Centralized* dan *Distributed Edge*. Pengujian dibagi menjadi dua kelompok skenario yang memiliki konfigurasi berbeda dan dianalisis sesuai konteksnya masing-masing:

1. **Eksperimen Perbandingan Berpasangan ($N = 5$ Replikasi)**: Dijalankan melalui `scripts/run_stage6_benchmark.ps1` menggunakan `standalone_simulator.py` dengan empat sensor standar (`SENSOR_01` sampai `SENSOR_04`) tanpa injeksi anomali. Setiap replikasi ($r = 1 \dots 5$) mengirimkan tepat **250 siklus $\times$ 4 sensor = 1.000 pesan mentah** dengan interval `0,04` detik, jendela waktu `5,0` detik, `QoS 1`, dan *seed* identik (`100 + r`) secara bergantian antara mode *Centralized* dan *Distributed* pada perangkat laptop yang sama (durasi pengamatan tetap ~23 detik per run).
2. **Pengujian Multi-Beban Docker dan *Fault Isolation***: Dijalankan sepenuhnya di dalam kontainer Docker (`docker-compose.yml` melalui `scripts/run_experiments.ps1`) menggunakan `sensor_simulator.py` dengan injeksi anomali sebesar **10%** (`ANOMALY_RATE = 0,10`) selama 20 detik emisi pada tiga tingkat beban: **Low** (4 sensor, interval `500 ms`), **Medium** (20 sensor, interval `100 ms`), dan **High** (50 sensor, interval `50 ms`). Selain itu, dilakukan pengujian *fault isolation* pada mode *Distributed* dengan menghentikan `aq-edge-node-1` secara paksa di tengah simulasi (`docker compose stop edge-node-1`).

### C.4.2 Variabel dan Metrik Evaluasi
Evaluasi kinerja sistem menggunakan lima metrik utama berikut:

1. **Data Reduction (%)**: Persentase pengurangan jumlah pesan maupun volume byte yang diterima Central Server terhadap total data mentah yang dihasilkan sensor:
   $$\text{Data Reduction (\%)} = \frac{D_{\text{raw}} - D_{\text{central\_in}}}{D_{\text{raw}}} \times 100\%$$
2. **Processing Time (`ms/window`)**: Durasi komputasi murni satu jendela waktu menggunakan `time.perf_counter_ns()`, diukur terpisah pada Edge Node (`avg_edge_proc_ms`) dan Central Server (`avg_central_proc_ms`).
3. **CPU Utilization (`%` dan `detik`)**: Total waktu CPU (*user + system*) yang dikonsumsi proses Central Server (`central_cpu_time_s`) serta persentasenya terhadap durasi pengamatan (`central_cpu_util_pct = central_cpu_time_s / duration_s * 100%`) yang dihitung pada **basis satu core CPU**.
4. **End-to-End Latency (`ms`)**: Diukur melalui dua indikator, yaitu `avg_win_end_latency_ms` (selang waktu sejak jendela 5 detik ditutup hingga selesai dicatat di Central Server) dan `avg_last_raw_latency_ms` (selang waktu sejak data mentah terakhir pada jendela dibuat hingga selesai dicatat di Central Server).
5. **Throughput (`msg/s`)**: Laju pesan mentah yang ditangani sistem per detik selama durasi pengamatan (`total_raw_msgs / duration_s`).

### C.4.3 Hasil Pengujian Awal Prototipe dan Analisis Objektif
Hasil statistik dari lima replikasi berpasangan ($N = 5$, dihitung dengan rata-rata dan standar deviasi sampel $ddof = 1$) dirangkum pada **Tabel C.4** dan divisualisasikan pada **Gambar C.5**.

**Tabel C.4** Hasil Statistik Eksperimen Berpasangan ($N = 5$ Replikasi, 4 Sensor, 1.000 Pesan/Run)

| Metrik Evaluasi | Centralized ($\text{Mean} \pm \text{Std}$) | Distributed Edge ($\text{Mean} \pm \text{Std}$) | Perbandingan / Catatan |
|---|---:|---:|---|
| Total Pesan Mentah | `1000,0 ± 0,0` | `1000,0 ± 0,0` | Jumlah input identik 100% |
| Total Byte Mentah (B) | `212.491,0 ± 16,55` | `212.491,0 ± 16,55` | Volume input identik 100% |
| Pesan Diterima Central | `1000,0 ± 0,0` | `8,0 ± 0,0` | **Reduksi pesan `99,20%`** |
| Volume Data ke Central (B) | `212.491,0 ± 16,55` | `6.326,8 ± 3,77` | **Reduksi volume data `97,02%`** |
| *Central Processing Time* (ms/win) | `1,9693 ± 0,8226` | `0,0250 ± 0,0043` | ~78,8× lebih rendah di Central |
| *Edge Processing Time* (ms/win) | `0,0000 ± 0,0000` | `6,0978 ± 1,5027` | Komputasi dipindahkan ke Edge 1 & 2 |
| *Central CPU Utilization* (% 1 core) | `1,658 ± 0,2184` | `0,228 ± 0,0383` | Penurunan 86,2% pada basis 1 core |
| *Central CPU Time* (s) | `0,3812 ± 0,0501` | `0,0531 ± 0,0085` | Turun dari `0,3812 s` ke `0,0531 s` |
| *Window-End Latency* (ms) | `3,1083 ± 1,6734` | `18,0580 ± 3,3956` | *Overhead* `~14,95 ms` akibat hop MQTT |
| *Last-Raw Latency* (ms) | `1187,3640 ± 76,1319` | `984,5926 ± 65,0556` | Terdistorsi *tail-window* (lihat analisis) |
| *Throughput* Pengamatan (msg/s) | `43,460 ± 0,0100` | `43,456 ± 0,0152` | *Average observation throughput* (~23s) |

*[Saran Penempatan **Gambar C.5**: `data/results/stage6_summary_dashboard.png`.]*  
**Judul Gambar C.5**: Perbandingan Kinerja *Centralized* dan *Distributed Edge* pada Eksperimen Berpasangan ($N = 5$ Replikasi, $\text{Mean} \pm \text{Std}$).  
**Keterangan Gambar C.5**: Menampilkan perbandingan volume data masuk ke Central Server (`-97,0%`), waktu pemrosesan Central Server, utilisasi CPU Central Server (basis 1 core), dan latensi akhir.

Berdasarkan **Tabel C.4** dan inspeksi log mentah per batch, terdapat empat temuan objektif utama:

1. **Efisiensi Komunikasi dan Pergeseran Beban Pemrosesan**: Pada input yang sama persis (`1.000` pesan; `212.491,0` byte), arsitektur *Distributed Edge* menurunkan pesan masuk ke Central Server sebesar **99,20%** (`1000` $\rightarrow$ `8`) dan volume data sebesar **97,02%** (`212.491` byte $\rightarrow$ `6.326,8` byte). Waktu pemrosesan per jendela di Central Server berkurang dari `1,9693 ms` menjadi `0,0250 ms`, dan utilisasi CPU Central Server (basis satu core) turun dari `1,658%` menjadi `0,228%`. Pengurangan ini terjadi karena beban komputasi berpindah ke kedua Edge Node, yang tercermin dari nilai `avg_edge_proc_ms` sebesar `6,0978 ms` dan catatan `edge_cpu_time_s` pada berkas batch (misalnya pada replikasi 1 tercatat CPU kumulatif sekitar `0,531 s` di `edge_node_1` dan `0,563 s` di `edge_node_2`).
2. **Analisis Latensi dan *Overhead* Hop MQTT**: Indikator `window_end_latency` menunjukkan mode *Centralized* mencatat `3,11 ms` (`3,1083 ms`), sedangkan mode *Distributed* mencatat `18,06 ms` (`18,0580 ms`). Terdapat *overhead* sekitar **14,95 ms** pada arsitektur *Distributed* akibat serialisasi ulang ringkasan dan tambahan satu kali lompatan (*hop*) melalui broker Mosquitto sebelum diterima Central Server. Sebaliknya, nilai `avg_last_raw_latency_ms` (`1187,36 ms` vs `984,59 ms`) tidak digunakan sebagai bukti bahwa *Distributed* lebih cepat, karena pemeriksaan pada CSV batch menunjukkan angka tersebut didominasi oleh waktu tunggu jendela ke-4 yang tidak penuh (*tail window*) setelah simulator menyelesaikan siklus ke-250.
3. **Interpretasi Throughput**: Nilai *throughput* sekitar `43,46 msg/s` pada kedua mode merupakan *average observation throughput* yang dihitung terhadap total durasi pengamatan tetap sekitar `23` detik (`1000 / 23 s`), sehingga tidak merepresentasikan kapasitas maksimum sistem.
4. **Skalabilitas Multi-Beban Docker dan *Fault Isolation***: Pengujian tambahan pada Docker Compose dengan `sensor_simulator.py` (`10%` injeksi anomali) pada **Tabel C.5** dan **Gambar C.6** memperlihatkan konsistensi pola reduksi beban ketika jumlah sensor ditingkatkan dari 4 hingga 50 sensor. Pada beban **High** (50 sensor, *throughput* sekitar `694 msg/s`), jumlah pesan masuk ke Central pada mode *Distributed* tetap konstan `10` pesan (reduksi pesan `99,95%`, reduksi byte `99,84%`), dan total waktu CPU Central Server turun dari `4,00 s` menjadi `0,04 s`. Selain itu, pada uji *fault isolation*, penghentian `aq-edge-node-1` menghentikan aliran `zone1` setelah flush buffer terakhirnya, sementara `aq-edge-node-2` (`zone2`) dan `aq-central-distributed` tetap beroperasi normal memproses jendela berikutnya (`raw=20 -> 1 msg`).

**Tabel C.5** Ringkasan Hasil Uji Skalabilitas Multi-Beban Docker (4, 20, dan 50 Sensor; `ANOMALY_RATE = 0,10`)

| Skenario Beban | Mode | Total Raw Msgs | Pesan ke Central | Reduksi Pesan | Byte ke Central | Reduksi Byte | Central CPU Time (s) | Throughput (msg/s) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| **Low** (4 sensor, 500 ms) | Centralized | 160 | 160 | 0,00% | 30.447 | 0,00% | 0,12 | 5,60 |
| **Low** (4 sensor, 500 ms) | Distributed | 160 | 10 | 93,75% | 6.002 | 80,29% | 0,04 | 5,68 |
| **Medium** (20 sensor, 100 ms) | Centralized | 3.972 | 3.972 | 0,00% | 760.887 | 0,00% | 1,08 | 139,00 |
| **Medium** (20 sensor, 100 ms) | Distributed | 3.972 | 10 | 99,75% | 6.083 | 99,20% | 0,05 | 139,29 |
| **High** (50 sensor, 50 ms) | Centralized | 19.761 | 19.761 | 0,00% | 3.796.130 | 0,00% | 4,00 | 694,48 |
| **High** (50 sensor, 50 ms) | Distributed | 19.754 | 10 | 99,95% | 6.132 | 99,84% | 0,04 | 693,45 |

*[Saran Penempatan **Gambar C.6**: `data/results/chart_1_data_reduction.png`.]*  
**Judul Gambar C.6**: Perbandingan Jumlah Pesan dan Volume Data ke Central Server pada Pengujian Multi-Beban (Low, Medium, High).  
**Keterangan Gambar C.6**: Menunjukkan bahwa peningkatan beban sensor hingga 50 sensor meningkatkan lalu lintas ke Central Server secara linear pada mode *Centralized*, sedangkan pada mode *Distributed Edge* volume komunikasi tetap rendah dengan reduksi byte `80,3%` hingga `99,8%`.

### C.4.4 Keterbatasan Eksperimen
Hasil pengujian pendahuluan ini perlu dibaca dengan mempertimbangkan empat keterbatasan lingkungan simulasi:
1. Seluruh komponen—simulator, broker, Edge Node, dan Central Server—dijalankan pada **satu perangkat laptop** yang berbagi CPU, memori, dan **jaringan *loopback* lokal**, sehingga kontensi sumber daya antar-proses terjadi di mesin yang sama.
2. Prototipe belum terhubung ke perangkat sensor fisik maupun jaringan nirkabel/WAN nyata; oleh karena itu, penghematan bandwidth dinilai melalui pengurangan jumlah pesan dan volume byte (*payload reduction*), bukan melalui pengukuran kongesti tautan jaringan fisik.
3. Terdapat perbedaan konfigurasi antara pengujian $N=5$ (`standalone_simulator.py`, 4 sensor, tanpa injeksi anomali) dan pengujian multi-beban Docker (`sensor_simulator.py`, 4–50 sensor, `10%` injeksi anomali), sehingga hasil kedua kelompok tidak dicampur sebagai satu rangkaian pengukuran identik.
4. Pengukuran utilisasi CPU pada ringkasan `stage6_summary_stats.csv` berfokus pada proses Central Server (basis 1 core) serta waktu CPU kumulatif Edge Node pada berkas batch, belum mencakup pembatasan kuota CPU per kontainer secara keras.

---

## C.5 Manfaat yang Diharapkan

Berdasarkan arsitektur yang telah dirancang serta temuan awal pada prototipe simulasi, pengembangan sistem ini diharapkan memberikan manfaat sebagai berikut:

1. **Manfaat Arsitektur Pemrosesan Terdistribusi**: Pemisahan pemrosesan berdasarkan zona ke dalam *Edge Node* independen diharapkan dapat meningkatkan modularitas sistem pemantauan kualitas udara serta membatasi dampak gangguan lokal agar kegagalan pada satu zona tidak melumpuhkan pemantauan zona lainnya.
2. **Pengurangan Volume Komunikasi Jaringan**: Mekanisme validasi, penyaringan *outlier*, dan agregasi berkala di sisi Edge berpotensi menekan kebutuhan bandwidth komunikasi ke server pusat secara substansial apabila diterapkan pada lingkungan IoT dengan keterbatasan jaringan.
3. **Pengurangan Beban Central Server**: Dengan memindahkan pekerjaan pra-pemrosesan dan pembersihan data ke tepi jaringan, sumber daya komputasi pada server pusat diharapkan dapat terjaga efisiensinya sehingga lebih leluasa dialokasikan untuk integrasi data lintas wilayah, penyimpanan jangka panjang, dan pelaporan.
4. **Potensi Skalabilitas Sistem**: Pola arsitektur *publish–subscribe* berbasis topik zona dan model pemrosesan SPMD berpotensi memudahkan penambahan wilayah atau titik sensor baru pada masa mendatang dengan menambahkan unit Edge Node tanpa menimbulkan peningkatan beban linier pada Central Server.
5. **Potensi Pengembangan untuk Sensor Kualitas Udara Nyata**: Pada tahap penelitian lanjutan di luar prototipe simulasi saat ini, sistem ini berpotensi diadaptasi ke perangkat keras nyata—seperti penggunaan modul sensor partikulat fisik berbasis mikrokontroler dan komputer papan tunggal (*single-board computer*) sebagai Edge Node—disertai penguatan keamanan komunikasi (autentikasi klien dan enkripsi TLS pada broker Mosquitto) serta pengujian di jaringan multi-host terpisah.
