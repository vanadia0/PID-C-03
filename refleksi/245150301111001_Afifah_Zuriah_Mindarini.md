# Refleksi Individu — Afifah Zuriah Mindarini

- **Nama:** Afifah Zuriah Mindarini
- **NIM:** 245150301111001
- **Kelompok:** PID-C-03 (Topik 5 Varian B — Pemantauan Jaringan Kampus)
- **Peran / Komponen Utama:** Spark Structured Streaming (`src/streaming.py`, `src/spark/Dockerfile`), Deteksi Data Kotor Real-Time, Implementasi Tantangan Signature (SLA Window 5 Menit & *Moving-Average Band* 1 Jam ±3σ), Pemantauan *Heartbeat* Perangkat, Pengujian Streaming (`tests/test_streaming.py`), serta Penyusunan Proposal (`Proposal/`).

## 1. Kontribusi yang Dikerjakan

Fokus tanggung jawab saya berada pada pemrosesan aliran data *real-time* dari Apache Kafka hingga menghasilkan metrik bersih, status kesehatan perangkat, dan *alert* instan:

- **Pemrosesan Multi-Stream di Spark (`src/streaming.py`):** Membangun aplikasi PySpark yang menjalankan tiga *streaming query* secara paralel dari Kafka: (1) pemrosesan *micro-batch* untuk penyimpanan data mentah ke MongoDB sekaligus pemeriksaan kualitas data, status *heartbeat*, dan anomali trafik; (2) agregasi *window* 1 menit ber-*watermark* 2 menit untuk menghitung trafik *switch*, rata-rata latensi, dan total klien WiFi per gedung; serta (3) agregasi *window* 5 menit untuk mengevaluasi kepatuhan SLA per gedung.
- **Pemeriksaan & Penanganan Data Kotor Algoritmik:** Mengimplementasikan fungsi `normalize_payload()` dan ekspresi Spark SQL yang menormalisasi satuan tidak konsisten (`kbps`, `bps`, `gbps` ke `Mbps`, serta `percent`/`%`), menolak satuan ambigu (`"unknown"`) menjadi `NULL` agar tidak mencemari rata-rata, mendeteksi *counter reset* dari penurunan nilai kumulatif antar-pesan (`curr < prev`), serta mendeteksi perangkat tanpa *heartbeat* > 120 detik menjadi berstatus `offline` (`HEARTBEAT_OFFLINE`).
- **Tantangan Signature Varian B (SLA & *Moving-Average Band*):** Mengambil nilai ambang langsung dari MySQL (`dim_threshold`) untuk memicu *alert* `LATENCY_P95` (ketika `percentile_approx` P95 latensi 5 menit > 100 ms) dan `PACKET_LOSS` (> 2%), serta memelihara jendela geser trafik 1 jam per *switch* untuk menandai lonjakan di luar pita $[\mu - 3\sigma,\ \mu + 3\sigma]$ sebagai `TRAFFIC_ANOMALY`.
- **Integrasi Sink Real-Time & Unit Test:** Menyimpan hasil ke MongoDB (`network_telemetry`) dan melakukan *upsert* ke tabel real-time PostgreSQL (`rt_metrics_1m`, `rt_sla_5m`, `rt_device_status`, `rt_alerts`, `rt_traffic_anomalies`), dilengkapi pengujian logika di `tests/test_streaming.py` dan pemaketan JAR Kafka di `src/spark/Dockerfile`.

## 2. Kendala yang Dihadapi dan Cara Mengatasinya

- **Kegagalan Parsing JSON Akibat Satuan Kotor Bertipe String:** Ketika simulator menyisipkan nilai seperti `"45000 kbps"` atau `"unknown"` pada field yang biasanya berupa angka, pemanggilan `from_json()` dengan tipe `DoubleType` berisiko menghilangkan nilai atau merusak pembacaan baris. Saya mengatasinya dengan mendeklarasikan seluruh field metrik pada `PAYLOAD_SCHEMA` sebagai `StringType`, lalu memvalidasi pola angka dan mengonversi satuannya menggunakan *regular expression* di Spark.
- ***False Positive* Anomali Trafik saat Sistem Baru Menyala:** Pada detik-detik awal *streaming* berjalan, jumlah sampel histori belum cukup stabil sehingga standar deviasi sangat kecil dan fluktuasi normal mudah dianggap melampaui $\mu \pm 3\sigma$. Masalah ini diselesaikan dengan menerapkan syarat *warm-up* jumlah sampel minimum sebelum evaluasi pita rata-rata bergerak diaktifkan.
- **Waktu Startup Spark & Duplikasi Alert:** Mengunduh paket konektor Kafka via `--packages` setiap kali container menyala membuat startup lambat dan rentan gagal jaringan, sehingga saya memindahkan proses *prefetch* JAR langsung ke tahap build image di `src/spark/Dockerfile`. Untuk mencegah *alert* yang sama tercatat berulang kali pada setiap *trigger* *update* window, saya menambahkan `dedup_key` unik dengan mekanisme `ON CONFLICT DO UPDATE` dan MongoDB `UpdateOne(..., upsert=True)`.

## 3. Pembelajaran yang Diperoleh

Saya memperoleh pemahaman mendalam mengenai bagaimana Spark Structured Streaming menangani data kontinu menggunakan kombinasi *event-time window*, *watermark* untuk mengakomodasi keterlambatan pesan, dan operasi `foreachBatch` untuk logika *stateful* lintas *sink*. Saya juga belajar bahwa kualitas data harus sudah dijaga sejak jalur *streaming* — bukan hanya mengandalkan pembersihan batch di akhir — agar *dashboard* pemantauan operasional tidak menampilkan lonjakan palsu kepada tim jaringan.
