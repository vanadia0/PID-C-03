# Laporan Proyek Akhir Pengolahan dan Integrasi Data (PID)

## Kelompok PID-C-03 — Topik 5 Varian B: Pemantauan Jaringan Kampus

| Nama Anggota              | NIM             | Peran Utama                                                                              |
| ------------------------- | --------------- | ---------------------------------------------------------------------------------------- |
| Raiva Nadia Hanny Handoko | 245150300111041 | Simulator Python, MQTT, Bridge Kafka, Skema & Fondasi                                    |
| Afifah Zuriah Mindarini   | 245150301111001 | Spark Structured Streaming, Data Quality, SLA, Heartbeat, Anomali Trafik                 |
| Ferry Rizky Kurniawan     | 245150307111051 | MySQL Master Data, Airflow DAG, ETL Pandas, Warehouse Star Schema, Dashboard & Integrasi |

---

## 1. Diagram Arsitektur Sistem

```mermaid
flowchart LR
    SIM["Simulator Python\n(24 Perangkat, ~24 msg/s)"] -->|MQTT JSON| MQTT["Eclipse Mosquitto\n(Port 1883)"]
    MQTT -->|Subscribe telemetry & audit| BR["MQTT-Kafka Bridge\n(src/ingest.py)"]
    BR -->|campus.telemetry & campus.audit| KFK["Apache Kafka\n(KRaft)"]
    KFK --> SPK["Spark Structured Streaming\n(src/streaming.py)"]

    SPK -->|Raw + Quality Events| MONGO["MongoDB\n(network_telemetry)"]
    SPK -->|Window 1m, SLA 5m,\nDevice Status, Alerts| PGRT["PostgreSQL Real-Time\n(rt_* tables)"]

    MYSQL["MySQL Master Data\n(dim_building, dim_device,\ndim_threshold)"] --> SPK
    MYSQL --> ETL["Airflow DAG\nETL Pandas + Data Quality\n(src/etl/etl_network.py)"]
    MONGO -->|Backfill 7 Hari + Live Raw| ETL
    ETL --> PGDW["PostgreSQL Warehouse\n(Star Schema)"]

    PGRT --> GRAF["Grafana (:3000)\nReal-Time & Historis"]
    PGDW --> GRAF
    PGRT --> FLASK["Flask Dashboard (:5000)\nReal-Time & Historis"]
    PGDW --> FLASK
    MONGO --> FLASK
    MYSQL --> FLASK
```

Seluruh sistem dijalankan secara lokal dengan satu perintah `docker compose up -d --build` tanpa layanan cloud berbayar.

---

## 2. Daftar Perangkat & Skema Pesan

Sistem mensimulasikan **24 perangkat jaringan** yang tersebar pada **2 gedung** (`B-01`: Gedung A dan `B-02`: Gedung B) dengan laju pengiriman ~1 pesan per detik per perangkat (~24 pesan/detik total):

| Jenis Perangkat |        Jumlah | Contoh ID                  | Field Metrik (`data`)                                 | Rentang Normal                     |
| --------------- | ------------: | -------------------------- | ----------------------------------------------------- | ---------------------------------- |
| Switch          |  8 (4/gedung) | `SW-B01-01` .. `SW-B02-04` | `port_in_mbps`, `port_out_mbps`, `errors`, `uptime_s` | Utilisasi < 70%, counter kumulatif |
| Access Point    | 12 (6/gedung) | `AP-B01-01` .. `AP-B02-06` | `clients`, `rssi_avg_dbm`, `channel_util_pct`         | Klien naik jam kuliah, turun malam |
| Latency Probe   |  4 (2/gedung) | `LP-B01-01` .. `LP-B02-02` | `latency_ms`, `packet_loss_pct`, `target`             | Latensi < 50 ms, loss < 1%         |

### Contoh Skema Pesan JSON (Envelope Wajib)

```json
{
  "device_id": "SW-B01-01",
  "device_type": "switch",
  "building_id": "B-01",
  "timestamp": "2026-12-04T09:15:02Z",
  "data": {
    "port_in_mbps": 44.21,
    "port_out_mbps": 25.18,
    "errors": 14,
    "uptime_s": 87302
  },
  "run_metadata": {
    "run_id": "campus-demo-1",
    "flash_crowd": "false"
  }
}
```

Validasi kontrak skema terdokumentasi pada `schemas/telemetry.schema.json`.

---

## 3. Desain Star Schema Data Warehouse

Warehouse PostgreSQL (`network_warehouse`) dibangun menggunakan pola **Star Schema** dengan **4 tabel dimensi** dan **4 tabel fakta** (ditambah 5 tabel `rt_*` sebagai sink agregat real-time Spark yang terpisah):

```mermaid
erDiagram
    dim_time ||--o{ fact_device_metric_hourly : "time_key"
    dim_building ||--o{ fact_device_metric_hourly : "building_key"
    dim_device ||--o{ fact_device_metric_hourly : "device_key"

    dim_time ||--o{ fact_sla_window : "time_key"
    dim_building ||--o{ fact_sla_window : "building_key"

    dim_time ||--o{ fact_alert : "time_key"
    dim_building ||--o{ fact_alert : "building_key"
    dim_device ||--o{ fact_alert : "device_key"
    dim_alert_type ||--o{ fact_alert : "alert_type_key"

    dim_time ||--o{ fact_data_quality : "time_key"

    dim_building {
        int building_key PK
        varchar building_id UK
        varchar building_name
    }
    dim_device {
        int device_key PK
        varchar device_id UK
        varchar device_type
        varchar building_id
    }
    dim_time {
        int time_key PK
        timestamp full_timestamp UK
        date date_value
        smallint hour_value
        varchar day_name
    }
    dim_alert_type {
        int alert_type_key PK
        varchar alert_code UK
        varchar alert_name
    }
    fact_device_metric_hourly {
        bigint metric_id PK
        int time_key FK
        int building_key FK
        int device_key FK
        numeric avg_traffic_mbps
        numeric max_traffic_mbps
        numeric avg_clients
        numeric avg_latency_ms
        numeric avg_packet_loss_pct
        int quality_rejected_count
    }
    fact_sla_window {
        bigint sla_id PK
        int time_key FK
        int building_key FK
        numeric latency_p95_ms
        numeric packet_loss_pct
        numeric sla_compliance_pct
        boolean compliant
    }
    fact_alert {
        bigint alert_id PK
        int time_key FK
        int building_key FK
        int device_key FK
        int alert_type_key FK
        varchar severity
        text message
    }
    fact_data_quality {
        bigint quality_id PK
        int time_key FK
        varchar issue_type
        int inserted_count
        int caught_count
    }
```

---

## 4. Ringkasan Data Quality (Disisipkan vs. Tertangkap)

Simulator menyisipkan **3 kategori data kotor utama** secara sengaja dan terkontrol (parameter probabilitas & jadwal dapat diatur melalui `.env`):

1. **Counter reset (`counter_reset`):** nilai kumulatif `errors` dan `uptime_s` switch tiba-tiba turun ke `0` (simulasi reboot). Pipeline mendeteksi secara algoritmik dari penurunan nilai terhadap sampel sebelumnya, mencatat quality event, dan menandai agar tidak menghasilkan delta negatif.
2. **Satuan tidak konsisten (`unit_normalized` & `ambiguous_unit`):** throughput dikirim dalam `kbps` / `bps` / `gbps` (dinormalisasi ke `Mbps`), sedangkan unit ambigu seperti `"unknown"` ditolak (`NULL`) dan dilaporkan pada penghitung kualitas.
3. **Missing heartbeat (`missing_heartbeat`):** perangkat berhenti mengirim pesan sepenuhnya selama > 120 detik (tanpa mengisi trafik nol sintetis). Spark menandai perangkat `offline` dan memunculkan alert `HEARTBEAT_OFFLINE`; audit ground truth dikirim terpisah melalui topik `campus.audit` agar deteksi tetap murni tanpa mencontek label.

### Tabel Hasil Pengujian Data Quality

Berdasarkan eksekusi ETL (`80.531` baris telemetri bersih gabungan _backfill_ 7 hari + _live streaming_) dan query `fact_data_quality` pada PostgreSQL Warehouse:

| Jenis Data Kotor                  | Mekanisme Penanganan                                                          | Backfill 7 Hari (Deterministik) — Disisipkan | Backfill 7 Hari — Tertangkap | Total Aktual (Backfill + Live) — Disisipkan | Total Aktual — Tertangkap |         Tingkat Deteksi |
| --------------------------------- | ----------------------------------------------------------------------------- | -------------------------------------------: | ---------------------------: | ------------------------------------------: | ------------------------: | ----------------------: |
| `counter_reset`                   | Deteksi algoritmik penurunan state `errors`/`uptime_s`; exclude delta negatif |                                            6 |                            6 |                                         755 |                       555 |               73,5% [1] |
| `unit_normalized` (`kbps`, `bps`) | Normalisasi otomatis ke `Mbps`                                                |                                           14 |                           14 |                                       1.288 |                     1.226 |               95,2% [2] |
| `ambiguous_unit` (`unknown`)      | Ditolak dari agregat & dicatat `quality_rejected_count`                       |                                            7 |                            7 |                                         130 |                       130 |                  100,0% |
| `missing_heartbeat` (> 120s)      | Status `offline` + alert `HEARTBEAT_OFFLINE`; tanpa nilai nol palsu           |                                            7 |                            7 |                                          17 |                        41 |   100,0% (+24 riil) [3] |

Catatan deteksi algoritmik murni (tanpa mencontek label audit):

- `[1]` Pada `counter_reset`, deteksi didasarkan pada penurunan nilai kumulatif (`curr < prev`). Injeksi reset yang terjadi saat counter baru bernilai `0` di awal sesi atau dua reset beruntun tidak membentuk penurunan semu.
- `[2]` Selisih kecil pada `unit_normalized` berasal dari pesan in-flight saat jeda restart container sebelum micro-batch Spark menulis ke MongoDB.
- `[3]` Seluruh 17 outage terjadwal berhasil tertangkap (`100%`), ditambah 24 kejadian offline riil pada 24 perangkat ketika terjadi jeda pengiriman saat restart layanan.

---

## 5. Hasil Tantangan Signature (Varian B — Jaringan Kampus)

1. **Deteksi Pelanggaran SLA (Window 5 Menit):**
   - Spark Structured Streaming menghitung `percentile_approx(latency_ms, 0.95)` dan rata-rata `packet_loss_pct` per gedung per window 5 menit menggunakan threshold dari MySQL (`latency_p95_ms = 100 ms`, `packet_loss_pct = 2%`).
   - Saat simulasi _flash crowd_ aktif, alert `LATENCY_P95` dan `PACKET_LOSS` tercatat di `rt_alerts`, `streaming_alerts`, dan dimuat ke `fact_alert` (contoh aktual pada tangkapan layar berikut: lonjakan `P95 = 168,74 ms` pada Gedung B langsung ditandai **MELANGGAR**).

   ![Tampilan Real-Time Dashboard Flask — Status Pipeline & Deteksi Pelanggaran SLA Gedung B](image-1.png)

2. **Deteksi Anomali Trafik (Moving-Average Band 1 Jam ± 3σ):**
   - Spark menjaga histori trafik 1 jam per `(building_id, device_id)` (dengan _warm-up_ minimum sampel untuk menghindari _false positive_ awal) dan menandai setiap nilai di luar $[\mu - 3\sigma,\ \mu + 3\sigma]$ ke `rt_traffic_anomalies` dan `streaming_alerts`.
   - Lonjakan _flash crowd_ (2,6× beban jam kuliah) berhasil dibedakan dari pola kenaikan normal jam kuliah.

3. **Laporan Kepatuhan SLA Harian per Gedung & Gedung Paling Bermasalah (7 Hari):**
   - Hasil query agregasi `fact_sla_window`, `fact_alert`, dan `dim_building` pada PostgreSQL Warehouse:

   | `building_id` | `building_name` | `total_alert` | `avg_sla_pct` |
   | ------------- | --------------- | ------------: | ------------: |
   | `B-02`        | Gedung B        |           304 |        94,77% |
   | `B-01`        | Gedung A        |            63 |        99,42% |

---

## 6. Tiga Temuan Berbasis Data

1. **Temuan 1 — Perbedaan Kepatuhan SLA Antar Gedung (Gedung Paling Bermasalah):**
   Berdasarkan agregasi `fact_sla_window` dan `fact_alert` selama 7 hari (`80.531` baris bersih), **Gedung B (`B-02`)** merupakan gedung paling bermasalah dibandingkan Gedung A (`B-01`), dengan rata-rata kepatuhan SLA **`94,77%`** vs **`99,42%`** dan total **`304` alert** (dibandingkan **`63` alert** pada Gedung A). Penurunan SLA di Gedung B terkonsentrasi pada jam sibuk perkuliahan (10:00–11:00 UTC) terutama saat puncak _flash crowd_ pendaftaran KRS.
2. **Temuan 2 — Pola Beban Jam Kuliah vs Malam Hari dan Lonjakan Flash Crowd:**
   Analisis `fact_device_metric_hourly` menunjukkan rata-rata trafik total per switch dan jumlah klien WiFi pada jam kuliah (07:00–18:00) mencapai sekitar **`3,44×`** beban malam hari (**`59,13 Mbps`** pada jam kuliah vs **`17,18 Mbps`** pada malam hari). Saat terjadi _flash crowd_, trafik switch melonjak hingga 2,6× beban siang dan melampaui batas atas _moving-average band_ ($\mu + 3\sigma$), berkorelasi langsung dengan lonjakan latensi P95 di atas 100 ms serta _packet loss_ di atas 2%.
3. **Temuan 3 — Dampak Penanganan Data Kotor terhadap Validitas Metrik:**
   Tanpa penanganan kualitas data pada `80.531` sampel telemetri, **`1.226`** sampel bertipe `kbps`/`bps` akan terbaca ribuan hingga jutaan kali lebih besar dari nilai `Mbps` sebenarnya, **`130`** payload unit ambigu (`"unknown"`) akan memicu kegagalan parsing, **`555`** kejadian penurunan _counter reset_ akan merusak perhitungan delta error kumulatif menjadi negatif, dan **`41`** kejadian _missing heartbeat_ berpotensi menurunkan rata-rata trafik secara semu bila diisi nilai nol. Pipeline berhasil menormalisasi, menolak, dan mengisolasi seluruh anomali kualitas tersebut sebelum masuk ke agregasi warehouse.

---

## 7. Pengujian & Reprodusibilitas (Termasuk Nilai Bonus)

- **Pengujian Otomatis Pipeline:** Tersedia 5 suite pengujian otomatis pada folder `tests/` (`test_foundation.py`, `test_simulator.py`, `test_ingest.py`, `test_streaming.py`, `test_etl_network.py`) yang memverifikasi kontrak inventaris 24 perangkat, konsistensi ID MySQL vs `campus.json`, kelengkapan service `docker-compose.yml`, normalisasi unit (`bps`/`kbps`/`gbps`), deteksi algoritmik `counter_reset` & `missing_heartbeat`, ambang SLA, serta _moving-average band_.
- **Validasi Skema:** Kontrak pesan JSON terdokumentasi di `schemas/telemetry.schema.json`.
- **Reprodusibilitas:** Sistem diuji bersih dengan `docker compose down -v && docker compose up -d --build` tanpa konfigurasi manual dan tanpa layanan cloud berbayar.

---

## 8. Pernyataan Penggunaan AI Generatif

Sesuai kebijakan mata kuliah PID, kelompok PID-C-03 mengungkapkan penggunaan alat AI generatif sebagai berikut:

| Bagian Proyek                                                                                                      | Alat AI yang Digunakan                    | Bentuk Bantuan                                                                                                                                                                       |
| ------------------------------------------------------------------------------------------------------------------ | ----------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Perancangan awal struktur spesifikasi, isu, dan kerangka kode simulator/streaming                                  | ChatGPT, GitHub Copilot, & Antigravity    | Membantu menyusun kerangka awal skrip Python, konfigurasi Docker Compose, dan unit test                                                                                              |
| Integrasi end-to-end Docker Compose, sinkronisasi kontrak MySQL–Spark–MongoDB–ETL–Grafana, dan audit kualitas kode | Antigravity (Google Deepmind)             | Membantu mengidentifikasi ketidaksesuaian kontrak antar komponen, menggabungkan `docker-compose.yml`, menambahkan query window Spark 1m/5m & panel real-time, serta menyusun laporan |
| Verifikasi, pengujian lokal, analisis temuan, demo, dan refleksi individu                                          | Dikerjakan langsung oleh anggota kelompok | Setiap anggota meninjau, menguji ulang di mesin lokal, dan memahami komponen tanggung jawab masing-masing                                                                            |
