# PID-C-03 — Pemantauan Jaringan Kampus (Topik 5, Varian B)

Pipeline pengolahan dan integrasi data **end-to-end** berbasis lokal (Docker Compose) untuk pemantauan telemetri jaringan kampus (**24 perangkat** di **2 gedung**: 8 switch, 12 access point, dan 4 latency probe).

## Anggota Kelompok & Pembagian Peran

| Nama                      | NIM             | Peran Utama                                                                              |
| ------------------------- | --------------- | ---------------------------------------------------------------------------------------- |
| Raiva Nadia Hanny Handoko | 245150300111041 | Simulator Python, MQTT, Kafka Bridge, Fondasi & Skema                                    |
| Afifah Zuriah Mindarini   | 245150301111001 | Spark Structured Streaming, Data Quality, SLA, Heartbeat, Anomali Trafik                 |
| Ferry Rizky Kurniawan     | 245150307111051 | MySQL Master Data, Airflow DAG, ETL Pandas, Star Schema Warehouse, Dashboard & Integrasi |

---

## Arsitektur Pipeline

```text
Simulator Python (24 perangkat, ~24 msg/s)
       │ MQTT (campus/telemetry/# & campus/audit/#)
       ▼
Eclipse Mosquitto ──▶ MQTT-Kafka Bridge ──▶ Apache Kafka (KRaft)
                                                  │
                                                  ▼
                                   Spark Structured Streaming
                                   ├─ Window 1m: trafik, klien WiFi total, latensi
                                   ├─ Window 5m: SLA P95 (>100ms) & loss (>2%)
                                   ├─ Moving-average band 1 jam (±3σ)
                                   ├─ Monitor heartbeat (>120s -> offline)
                                   └─ Data quality (counter reset, unit, heartbeat)
                                          │                     │
                                          ▼                     ▼
                                  MongoDB (Raw &         PostgreSQL Real-Time
                                  Streaming Sinks)       (rt_metrics_1m, rt_sla_5m,
                                          │               rt_device_status, rt_alerts)
                                          ▼                     │
MySQL (Master Data:              Airflow DAG (per jam)          │
dim_building, dim_device,   ──▶  ETL Pandas + Data Quality  ──▶ PostgreSQL Warehouse
dim_threshold)                   (7 hari backfill + live)       (Star Schema)
                                                                │
                                                                ▼
                                                Dashboard Real-Time & Historis
                                                (Grafana :3000 & Flask :5000)
```

---

## Menjalankan dari Nol (Reprodusibel)

### 1. Prasyarat

- Docker Desktop / Docker Engine dengan Docker Compose v2 (mendukung Windows, Linux, maupun macOS Intel/Apple Silicon).
- RAM minimal 6–8 GB tersedia untuk Docker.
- Port lokal `1883`, `3000`, `3306`, `5000`, `5432`, `8080`, `27018`, dan `29092` tidak sedang dipakai aplikasi lain *(khusus pengguna macOS yang mengaktifkan AirPlay Receiver di port `5000`, cukup ubah `DASHBOARD_PORT=5001` di `.env`)*.

### 2. Clone & Siapkan Environment

```bash
git clone https://github.com/vanadia0/PID-C-03.git
cd PID-C-03
cp .env.example .env
```

_(Langkah `cp .env.example .env` bersifat opsional karena seluruh variabel memiliki nilai default lokal di `docker-compose.yml`, namun disarankan agar mudah mengubah parameter simulasi)._

### 3. Jalankan Seluruh Stack

```bash
docker compose up -d --build
```

Perintah pertama akan mengunduh image dan membangun container `simulator`, `mqtt-kafka-bridge`, `spark-ingest` (dengan JAR Kafka terpasang permanen), `airflow`, dan `dashboard`.

Pantau status kesehatan seluruh service hingga `healthy` / `running`:

```bash
docker compose ps
```

### 4. Akses Antarmuka & Kredensial Lokal

| Layanan             | URL / Port            | Kredensial            | Fungsi                                                                         |
| ------------------- | --------------------- | --------------------- | ------------------------------------------------------------------------------ |
| **Flask Dashboard** | http://localhost:5000 | Tanpa login           | Dashboard Real-Time + Historis, status pipeline, tombol ETL                    |
| **Grafana**         | http://localhost:3000 | `admin` / `admin`     | Dashboard visualisasi Real-Time (Spark) & Historis 7 Hari (Warehouse)          |
| **Apache Airflow**  | http://localhost:8080 | `admin` / `admin`     | Orkestrasi DAG `network_warehouse_etl` (jadwal tiap jam)                       |
| **MySQL (Master)**  | `localhost:3306`      | `pid` / `pidpassword` | Database `network_master` (`dim_building`, `dim_device`, `dim_threshold`)      |
| **MongoDB (Raw)**   | `localhost:27018`     | `pid` / `pidpassword` | Database `network_telemetry` (`raw_network_metrics`, `streaming_alerts`, dll.) |
| **PostgreSQL (DW)** | `localhost:5432`      | `pid` / `pidpassword` | Database `network_warehouse` (Star Schema + tabel `rt_*`)                      |
| **MQTT Broker**     | `localhost:1883`      | Anonymous lokal       | Topik `campus/telemetry/#` & `campus/audit/#`                                  |
| **Kafka Broker**    | `localhost:29092`     | Plaintext lokal       | Topik `campus.telemetry` & `campus.audit`                                      |

---

## Alur Demo End-to-End

1. **Verifikasi Streaming Live (0–1 menit pertama):**
   - Buka **Flask Dashboard** (`http://localhost:5000`) dan pastikan keempat indikator (`MySQL`, `MongoDB`, `Warehouse`, `Streaming`) berstatus **OK / LIVE**.
   - Lihat bagian **Bagian 1 — Tampilan Real-Time**: dalam 10–60 detik muncul agregat window 1 menit (trafik switch, total klien WiFi per gedung), SLA window 5 menit, dan daftar 24 perangkat berstatus **ONLINE**.
2. **Jalankan Batch ETL 7 Hari + Data Streaming:**
   - Di Flask Dashboard tekan tombol **Jalankan ETL 7 Hari**, ATAU buka Airflow (`http://localhost:8080`) dan klik **Trigger DAG** pada `network_warehouse_etl`.
   - ETL membaca master perangkat & threshold dari **MySQL**, mengambil 7 hari backfill + data streaming dari **MongoDB**, membersihkan data kotor secara algoritmik, dan memuat ke **PostgreSQL Star Schema**.
3. **Verifikasi Tantangan Signature & Data Kotor Live:**
   - Simulator secara otomatis memicu siklus **Flash Crowd** (setelah 45 detik pertama, setiap 3 menit pada Gedung B) sehingga muncul lonjakan trafik di luar **moving-average band (±3σ)** dan **SLA breach** (`latency P95 > 100 ms` / `packet loss > 2%`).
   - Untuk memaksa flash crowd langsung tanpa menunggu jadwal otomatis:
     ```bash
     FLASH_CROWD=true docker compose up -d simulator
     ```
   - Simulator juga memicu **missing heartbeat outage** selama 135 detik (setelah ~35 detik pertama) pada satu perangkat secara bergiliran, sehingga setelah > 120 detik perangkat berubah menjadi **OFFLINE** dan memunculkan alert `HEARTBEAT_OFFLINE`.
4. **Buka Grafana (`http://localhost:3000`):**
   - Dashboard **PID-C-03 — Network Campus Telemetry (Real-Time & Historis)** otomatis terbuka di halaman utama, menampilkan panel real-time di bagian atas dan analisis historis 7 hari di bagian bawah.

---

## Query SQL Bukti Warehouse

Jalankan via `docker compose exec postgres psql -U pid -d network_warehouse`:

1. **Gedung paling bermasalah selama 7 hari:**

   ```sql
   SELECT b.building_name,
          COUNT(DISTINCT a.alert_id) AS total_alert,
          ROUND(AVG(s.sla_compliance_pct)::numeric, 2) AS avg_sla_pct
   FROM dim_building b
   LEFT JOIN fact_alert a ON a.building_key = b.building_key
   LEFT JOIN fact_sla_window s ON s.building_key = b.building_key
   GROUP BY b.building_key, b.building_name
   ORDER BY total_alert DESC, avg_sla_pct ASC;
   ```

2. **Tren kepatuhan SLA harian per gedung:**

   ```sql
   SELECT t.date_value, b.building_name,
          ROUND(AVG(f.sla_compliance_pct)::numeric, 2) AS compliance_pct
   FROM fact_sla_window f
   JOIN dim_building b ON b.building_key = f.building_key
   JOIN dim_time t ON t.time_key = f.time_key
   GROUP BY t.date_value, b.building_name
   ORDER BY t.date_value, b.building_name;
   ```

3. **Ringkasan Data Quality (Disisipkan vs Tertangkap):**
   ```sql
   SELECT issue_type, SUM(inserted_count) AS disisipkan, SUM(caught_count) AS tertangkap
   FROM fact_data_quality
   GROUP BY issue_type
   ORDER BY issue_type;
   ```

---

## Pengujian Otomatis

```bash
python -m unittest discover -s tests -p "test_*.py" -v
```

Untuk pengujian lengkap ETL + Flask (membutuhkan `pandas`, `psycopg2-binary`, `pymongo`, `pymysql`, `Flask`, `pytest`):

```bash
python -m pytest tests/test_etl_network.py -v
```

---

## Menghentikan Sistem

```bash
docker compose down
```

Untuk mereset seluruh volume data dari nol:

```bash
docker compose down -v
```
