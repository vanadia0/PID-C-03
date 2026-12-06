# Refleksi Individu — Raiva Nadia Hanny Handoko

- **Nama:** Raiva Nadia Hanny Handoko
- **NIM:** 245150300111041
- **Kelompok:** PID-C-03 (Topik 5 Varian B — Pemantauan Jaringan Kampus)
- **Peran / Komponen Utama:** Simulator Python (`src/simulator.py`), Bridge MQTT–Kafka (`src/ingest.py`), Fondasi Inventaris & Kontrak Skema (`config/campus.json`, `schemas/telemetry.schema.json`, `config/mosquitto.conf`), serta Pengujian Unit Awal (`tests/test_foundation.py`, `tests/test_simulator.py`, `tests/test_ingest.py`).

## 1. Kontribusi yang Dikerjakan

Pada proyek akhir ini, saya bertanggung jawab membangun fondasi hulu (*ingestion layer*) agar seluruh pipeline memiliki sumber telemetri yang realistis, terstruktur, dan reprodusibel:

- **Pemodelan Inventaris & Skema Telemetri:** Menyusun konfigurasi `config/campus.json` dan kontrak validasi `schemas/telemetry.schema.json` untuk **24 perangkat jaringan** yang tersebar merata di **2 gedung** (`B-01` Gedung A dan `B-02` Gedung B), terdiri atas 8 *switch* (`port_in_mbps`, `port_out_mbps`, `errors`, `uptime_s`), 12 *access point* WiFi (`clients`, `rssi_avg_dbm`, `channel_util_pct`), dan 4 *latency probe* (`latency_ms`, `packet_loss_pct`, `target`).
- **Simulator Pola Kampus & Skenario Data Kotor (`src/simulator.py`):** Mengembangkan simulator Python yang mempublikasikan ~24 pesan JSON/detik ke broker Eclipse Mosquitto (`campus/telemetry/<building_id>/<device_type>`). Saya memodelkan perbedaan beban jam perkuliahan (07:00–18:00) terhadap malam hari, lonjakan *Flash Crowd* pendaftaran KRS (2,6× beban normal disertai kenaikan latensi > 100 ms dan *packet loss* > 2%), serta injeksi terkontrol **4 jenis data kotor** (*counter reset*, satuan tidak konsisten `kbps`/`bps`/`percent`, satuan ambigu `"unknown"`, dan *missing heartbeat outage* > 120 detik) yang parameternya dapat diatur melalui `.env`.
- **Pemisahan Kanal Audit Ground-Truth:** Mengirimkan catatan injeksi data kotor ke topik MQTT terpisah (`campus/audit/quality`) agar komponen deteksi di hilir tidak mencontek label pada payload telemetri, namun tim tetap memiliki angka pembanding (*disisipkan vs. tertangkap*) yang akurat.
- **Bridge MQTT ke Apache Kafka (`src/ingest.py`) & Unit Test:** Membangun *bridge* yang berlangganan topik `campus/telemetry/#` dan `campus/audit/#` lalu meneruskannya ke Apache Kafka (mode KRaft) pada topik `campus.telemetry` dan `campus.audit` menggunakan `device_id` sebagai *message key*, dilengkapi pengujian otomatis pada `test_foundation.py`, `test_simulator.py`, dan `test_ingest.py`.

## 2. Kendala yang Dihadapi dan Cara Mengatasinya

- **Menjaga Konsistensi Counter Kumulatif saat *Counter Reset*:** Pada awalnya nilai `errors` dan `uptime_s` pada *switch* dibangkitkan secara acak per pesan, sehingga penurunan nilai saat *reboot* sulit dibedakan secara alami. Saya memperbaikinya dengan menyimpan *state* kumulatif per perangkat di memori simulator yang terus bertambah tiap detik, lalu mereset *state* tersebut kembali ke `0` ketika kejadian `counter_reset` disuntikkan.
- **Simulasi *Missing Heartbeat* Tanpa Data Nol Palsu:** Jika perangkat *offline* disimulasikan dengan mengirim angka trafik `0`, rata-rata trafik gedung akan ikut turun secara semu. Solusinya, saat sebuah perangkat memasuki jadwal *outage* (selama 135 detik agar melewati ambang 120 detik), simulator benar-benar menghentikan pengiriman pesan telemetri perangkat tersebut dan hanya mengirim satu catatan ke kanal `campus/audit/quality`.
- **Sinkronisasi Identitas Perangkat dengan Master Data MySQL:** Saat integrasi dengan tim *warehouse*, ID perangkat harus seragam di seluruh sistem. Saya menambahkan fungsi `load_inventory_from_mysql()` dengan *fallback* ke `campus.json` sehingga simulator membaca daftar perangkat aktif langsung dari database `network_master` di MySQL.

## 3. Pembelajaran yang Diperoleh

Melalui pengerjaan komponen ini, saya memahami alasan praktis mengapa arsitektur IoT memisahkan protokol ringan di sisi perangkat (MQTT) dari *message broker* terdistribusi berkapasitas tinggi (Apache Kafka) melalui komponen *bridge*. Penggunaan `device_id` sebagai *key* partisi Kafka terbukti sangat membantu menjaga keterurutan waktu pesan per perangkat saat diproses di tahap *streaming*. Selain itu, saya belajar bahwa menyepakati kontrak skema JSON dan penamaan ID sejak minggu pertama sangat krusial agar kerja paralel antar-anggota kelompok dapat disatukan tanpa merombak ulang kode.
