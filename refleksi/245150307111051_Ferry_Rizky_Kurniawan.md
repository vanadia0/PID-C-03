# Refleksi Individu — Ferry Rizky Kurniawan

- **Nama:** Ferry Rizky Kurniawan
- **NIM:** 245150307111051
- **Kelompok:** PID-C-03 (Topik 5 Varian B — Pemantauan Jaringan Kampus)
- **Peran / Komponen Utama:** Master Data MySQL (`sql/mysql/01_master_data.sql`), Desain Star Schema PostgreSQL (`sql/postgres/01_warehouse.sql`), Batch ETL Pandas & Data Quality (`src/etl/etl_network.py`, `tests/test_etl_network.py`), Orkestrasi Airflow DAG (`dags/network_warehouse_dag.py`, `src/airflow/Dockerfile`), Dashboard Flask (`src/dashboard/`) & Grafana (`grafana/provisioning/`), serta Integrasi End-to-End `docker-compose.yml`.

## 1. Kontribusi yang Dikerjakan

Saya bertanggung jawab atas lapisan penyimpanan referensi, orkestrasi ETL historis, pemodelan *data warehouse*, visualisasi antarmuka, dan penyatuan seluruh komponen kelompok menjadi satu sistem utuh:

- **Master Data MySQL & Star Schema PostgreSQL:** Merancang skema referensi `network_master` di MySQL (`dim_building`, `dim_device`, dan `dim_threshold`) sebagai satu-satunya sumber kebenaran daftar perangkat dan ambang SLA. Di sisi analitik, saya merancang `network_warehouse` di PostgreSQL dengan pola **Star Schema** yang terdiri dari **4 tabel dimensi** (`dim_building`, `dim_device`, `dim_time`, `dim_alert_type`) dan **4 tabel fakta** (`fact_device_metric_hourly`, `fact_sla_window`, `fact_alert`, `fact_data_quality`), berdampingan dengan tabel `rt_*` untuk jalur *real-time*.
- **Pipeline Batch ETL Pandas & Backfill 7 Hari (`src/etl/etl_network.py`):** Membangun proses ETL yang menyiapkan *backfill* historis 7 hari penuh apabila koleksi belum terisi, menggabungkannya dengan seluruh dokumen *live streaming* dari MongoDB (`80.531` baris bersih saat pengujian), menjalankan normalisasi satuan serta deteksi algoritmik *counter reset*, *missing heartbeat*, dan anomali *moving-average*, lalu memuatnya secara transaksional ke Star Schema.
- **Orkestrasi Airflow & Visualisasi Ganda (Flask + Grafana):** Menyusun DAG `network_warehouse_etl` pada Apache Airflow dengan jadwal per jam (`0 * * * *`), membangun aplikasi Flask (`:5000`) yang memantau status keempat komponen penyimpanan dan menyediakan pemicu ETL interaktif, serta mengonfigurasi *provisioning* otomatis *datasource* dan 16 panel *dashboard* Grafana (`:3000`).
- **Integrasi Docker Compose End-to-End:** Menyatukan seluruh 12 container beserta *healthcheck*, urutan `depends_on`, dan konfigurasi variabel `.env` agar sistem dapat dijalankan dari nol hanya dengan satu perintah `docker compose up -d --build`.

## 2. Kendala yang Dihadapi dan Cara Mengatasinya

- **Menyelaraskan Struktur Dokumen & Kontrak Antar-Komponen:** Saat menggabungkan hasil kerja anggota tim, dokumen *backfill* menyimpan field telemetri di level teratas sedangkan dokumen hasil *sink* Spark sempat membungkus payload di dalam sub-objek. Saya menambahkan fungsi ekstraksi adaptif `_extract_envelope()` pada ETL serta menyamakan seluruh ID gedung/perangkat agar mengacu pada `01_master_data.sql`.
- **Menjaga Tabel Real-Time Tetap Hidup Saat ETL Berjalan:** Karena ETL historis bersifat idempoten dengan melakukan `TRUNCATE ... CASCADE` sebelum memuat ulang dimensi dan fakta, tabel *streaming* tidak boleh ikut terhapus. Solusinya, saya memisahkan tabel sink Spark ke kelompok tabel `rt_*` yang tidak disentuh oleh proses `TRUNCATE` warehouse, serta memastikan query agregasi gedung paling bermasalah memakai `COUNT(DISTINCT alert_id)` / *subquery* agar tidak terduplikasi oleh relasi *join*.
- **Urutan Inisialisasi Database pada Container Airflow:** Pada konfigurasi awal container Airflow, penggunaan operator `&` di ujung rantai `&&` pada perintah Bash membuat `airflow db migrate` ikut berjalan di *background* bersamaan dengan `airflow scheduler`, sehingga *scheduler* sempat gagal sebelum tabel metadata selesai dibuat. Masalah ini berhasil dituntaskan dengan menjalankan `airflow db migrate` dan pembuatan akun `admin` secara sekuensial di *foreground* terlebih dahulu sebelum menyalakan `webserver` dan `scheduler`.

## 3. Pembelajaran yang Diperoleh

Proyek ini memberi pengalaman langsung mengintegrasikan arsitektur *Lambda/Hybrid* yang menggabungkan jalur cepat (*Spark Structured Streaming*) dan jalur analitik mendalam (*Airflow + Pandas ETL + Star Schema*) di atas satu ekosistem kontainer. Saya belajar bahwa keberhasilan integrasi sistem multi-database sangat ditentukan oleh kejelasan kontrak skema, kesiapan *healthcheck* antar-kontainer di Docker Compose, dan perancangan kode ETL yang idempoten sehingga aman dijalankan berulang kali tanpa merusak konsistensi laporan.
