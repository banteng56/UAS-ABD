# Proyek UAS Analisis Big Data: Analisis Kecelakaan Lalu Lintas AS (Docker, Hadoop, dan Spark)

Proyek ini membangun pipeline big data *end-to-end* jalur batch di atas klaster **Hadoop (HDFS & YARN)** dan **Apache Spark** yang dijalankan menggunakan **Docker Compose**. Dataset mentah disimpan di HDFS, diproses dengan MapReduce dan Apache Spark (DataFrame API & Spark SQL), disimpan kembali dalam format Parquet, lalu hasilnya divisualisasikan menggunakan Jupyter Notebook.

---

## 1. Dataset

- **Nama Dataset**: US Accidents (2016 - 2023) — `US_Accidents_March23.csv`
- **Sumber**: [Kaggle - US Accidents (2016 - 2023) oleh Sobhan Moosavi](https://www.kaggle.com/datasets/sobhanmoosavi/us-accidents)
- **Lisensi**: CC BY-NC-SA 4.0
- **Ukuran**: ~2,85 GB (`3.058.183.727` byte), **7.728.394 baris**, **46 kolom**

> File dataset mentah tidak diunggah ke repositori karena ukurannya melebihi batas GitHub (100 MB). Unduh `US_Accidents_March23.csv` dari tautan Kaggle di atas lalu letakkan ke dalam folder `data/US_Accidents_March23.csv` sebelum menjalankan klaster.

---

## 2. Arsitektur dan Struktur Proyek

Klaster terdiri dari 6 container dalam satu jaringan Docker Compose:
- **HDFS**: `namenode` dan `datanode` (`apache/hadoop:3.4.3`) untuk penyimpanan terdistribusi.
- **YARN**: `resourcemanager` dan `nodemanager` (`apache/hadoop:3.4.3`) untuk manajemen resource dan eksekusi MapReduce.
- **Spark Standalone**: `spark-master` dan `spark-worker` (dibangun dari `Dockerfile` berbasis `spark:4.3.0-python3`) untuk ETL, analisis DataFrame API, dan Spark SQL.

```text
.
├── Dockerfile               # Image Spark 4.3.0 dengan pandas & matplotlib
├── docker-compose.yml       # Konfigurasi klaster HDFS, YARN, dan Spark
├── config                   # Konfigurasi environment Hadoop & YARN
├── visualisasi.ipynb        # Notebook visualisasi hasil analisis
├── jobs/
│   ├── mapper.py            # Mapper Hadoop Streaming (hitung per State)
│   ├── reducer.py           # Reducer & Combiner Hadoop Streaming
│   └── analisis_batch.py    # Pipeline ETL Spark (Parquet) & 6 analisis bisnis
└── data/
    ├── US_Accidents_March23.csv  # Dataset mentah (unduh manual dari Kaggle)
    ├── output/                   # Hasil CSV & output MapReduce dari HDFS
    └── grafik/                   # Grafik PNG hasil visualisasi
```

---

## 3. Pertanyaan Bisnis yang Dijawab

1. Kapan waktu puncak kecelakaan terjadi berdasarkan jam, tahun, bulan, dan hari?
2. Negara bagian dan kota mana yang menjadi hotspot kecelakaan dengan dampak kemacetan terbesar?
3. Bagaimana pengaruh kondisi cuaca dan jarak pandang terhadap tingkat keparahan kecelakaan?
4. Bagaimana perbandingan jumlah, tingkat keparahan, dan durasi kecelakaan antara siang dan malam hari?
5. Fasilitas infrastruktur jalan mana (`Junction`, `Traffic_Signal`, `Crossing`, `Stop`) yang memiliki risiko kecelakaan berat paling tinggi?
6. Bagaimana distribusi tingkat keparahan (`Severity` 1–4) dan dampaknya terhadap panjang serta durasi kemacetan?

---

## 4. Prasyarat

- **Docker Desktop** (Windows/macOS) atau **Docker Engine + Compose plugin** (Linux)
- **RAM minimal 8 GB** (alokasi memori Docker disarankan minimal 6–8 GB)
- **Ruang disk kosong minimal 20 GB**
- **Python 3 + Jupyter** (dengan `pandas` dan `matplotlib`) untuk membuka `visualisasi.ipynb`

---

## 5. Langkah Menjalankan Proyek

### Langkah 1: Siapkan Dataset
Letakkan file `US_Accidents_March23.csv` hasil unduhan dari Kaggle ke dalam folder `data/`:
```text
data/US_Accidents_March23.csv
```

### Langkah 2: Jalankan Klaster Docker
Jalankan seluruh layanan (HDFS, YARN, dan Spark) dengan satu perintah:
```bash
docker compose up -d --build
```

Pastikan keenam container berstatus `Up` / `running`:
```bash
docker compose ps
```

Buka antarmuka web berikut di browser untuk memantau klaster:
- **HDFS NameNode UI**: http://localhost:9870 (pastikan bagian *Live Nodes* bernilai `1`)
- **YARN ResourceManager UI**: http://localhost:8088
- **Spark Master UI**: http://localhost:18080 (pastikan 1 worker terhubung)
- **Spark Worker UI**: http://localhost:18081

### Langkah 3: Uji YARN dengan Contoh MapReduce (`pi`)
```bash
docker compose exec resourcemanager yarn jar /opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.4.3.jar pi 10 15
```

### Langkah 4: Unggah Dataset ke HDFS
```bash
docker compose exec namenode hdfs dfs -mkdir -p /user/hadoop/raw
docker compose exec namenode hdfs dfs -put -f /data/US_Accidents_March23.csv /user/hadoop/raw/
docker compose exec namenode hdfs dfs -ls -h /user/hadoop/raw
```

### Langkah 5: Jalankan Job MapReduce pada Dataset
Job Hadoop Streaming menghitung jumlah kecelakaan untuk setiap negara bagian (`State`) dari seluruh baris dataset di HDFS:
```bash
docker compose exec resourcemanager hadoop jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.4.3.jar -files /opt/jobs/mapper.py,/opt/jobs/reducer.py -mapper "python3 mapper.py" -combiner "python3 reducer.py" -reducer "python3 reducer.py" -input /user/hadoop/raw/US_Accidents_March23.csv -output /user/hadoop/output/mapreduce_state
```

Lihat hasil MapReduce di HDFS:
```bash
docker compose exec namenode hdfs dfs -cat /user/hadoop/output/mapreduce_state/part-00000
```

> Jika ingin menjalankan ulang job MapReduce, hapus dulu folder output sebelumnya di HDFS:
> `docker compose exec namenode hdfs dfs -rm -r -f /user/hadoop/output/mapreduce_state`

### Langkah 6: Jalankan Pemrosesan dan Analisis Spark
Skrip `jobs/analisis_batch.py` membaca data mentah dari HDFS, melakukan pembersihan data (duplikat, nilai kosong, casting tipe data, dan filter data tidak wajar), menyimpan data bersih ke HDFS format **Parquet** (`/user/hadoop/clean/us_accidents_clean`), lalu menjalankan 6 analisis (DataFrame API & Spark SQL) dan menyimpan hasilnya ke HDFS dalam format Parquet serta CSV.

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --executor-memory 1536m /opt/jobs/analisis_batch.py
```

Periksa folder Parquet dan CSV hasil Spark di HDFS:
```bash
docker compose exec namenode hdfs dfs -ls -h /user/hadoop/clean /user/hadoop/output
```

### Langkah 7: Ekspor Hasil CSV dari HDFS ke Lokal & Visualisasi
Salin seluruh hasil CSV dan output MapReduce dari HDFS ke folder lokal `data/output/`:
```bash
docker compose exec namenode bash -c "rm -rf /data/output && mkdir -p /data/output && hdfs dfs -get /user/hadoop/output/*_csv /data/output/ && hdfs dfs -get /user/hadoop/output/mapreduce_state /data/output/"
```

Setelah itu, buka dan jalankan seluruh cell pada **`visualisasi.ipynb`** menggunakan Jupyter Notebook atau VS Code. Semua grafik akan tampil di notebook dan otomatis tersimpan ke folder `data/grafik/`.

---

## 6. Menghentikan dan Menyalakan Ulang Klaster

- **Menghentikan sementara (data di HDFS tetap aman)**:
  ```bash
  docker compose stop
  ```
  Untuk menyalakan kembali tanpa perlu upload ulang dataset ke HDFS:
  ```bash
  docker compose start
  ```
- **Menghapus container sepenuhnya**:
  ```bash
  docker compose down
  ```
  > Catatan: `docker compose down` akan menghapus data di dalam HDFS. Ulangi **Langkah 4** untuk mengunggah ulang dataset dari `data/US_Accidents_March23.csv`.

---

## 7. Kendala Umum dan Solusi

| Gejala | Penyebab Umum | Solusi |
| :--- | :--- | :--- |
| Port `8080` gagal bind di Windows | Port `8080` dipakai sistem/aplikasi lain | Port Spark Master UI sudah dipetakan ke `18080:8080` (akses via `http://localhost:18080`). |
| `Permission denied` saat Spark menulis ke HDFS | User Spark berbeda dengan pemilik folder `/user/hadoop` | `HADOOP_USER_NAME: hadoop` sudah diset pada service `spark-master` dan `spark-worker`. |
| `Live Nodes` di HDFS bernilai `0` | DataNode belum selesai terhubung ke NameNode | Tunggu 15–30 detik setelah `docker compose up -d`, lalu cek `docker compose logs datanode`. |
| Laptop melambat / container mati sendiri | RAM Docker tidak mencukupi | Pastikan alokasi RAM Docker Desktop minimal 6–8 GB dan jalankan job MapReduce serta Spark satu per satu. |
