# Büyük Veri Projesi Adımları ve Kullanılan Dosyalar

Bu büyük veri projesi, işlevlerine göre **6 ana grupta** toplanan dosyalardan oluşmaktadır:

---

## 1. Veri Üretimi, Dönüşüm ve Akış (5V) Modülleri
* [`generate_bigdata.py`](generate_bigdata.py): 1 GB+ ölçekli 5V (Task ve Pull Request) veri setlerini bellek dostu (chunked) olarak üreten ve `public/data/` klasörüyle senkronize eden ana motor.
* [`csv_to_parquet_converter.py`](csv_to_parquet_converter.py): Büyük CSV dosyalarını Snappy sıkıştırmalı kolon bazlı Parquet formatına dönüştüren ve sıkıştırma/hız karşılaştırması yapan araç.
* [`velocity_stream_simulator.py`](velocity_stream_simulator.py): 5V *Velocity* boyutu için Kafka / Spark Structured Streaming uyumlu canlı olay akışı (`jsonl`) üreten simülatör.

---

## 2. Dağıtık Mimari, Hadoop HDFS & Apache Spark Modülleri
* [`spark_analysis.py`](spark_analysis.py): PySpark (DataFrame, Spark SQL, Window API) ve Spark-Native fallback motoru ile dağıtık analiz ve benchmark raporu üreten betik.
* [`docker-compose.distributed.yml`](docker-compose.distributed.yml): 1 NameNode + 3 DataNode (`Replication Factor = 3`) Hadoop HDFS ve 1 Master + 2 Worker Apache Spark kümesi yapılandırması.
* [`hdfs_replication_manager.py`](hdfs_replication_manager.py): Veri setlerini HDFS'e (`/bigdata/data/`) yükleyen, replikasyon faktörünü 3 olarak ayarlayan ve `fsck` blok doğrulaması yapan yönetici betik.
* [`distributed_architecture_simulator.py`](distributed_architecture_simulator.py): 128 MB blok bölme, 3 replika dağıtımı, düğüm arızası (fault tolerance) ve kendini onarma (self-healing) simülatörü.

---

## 3. Karar Destek Arayüzü (Streamlit, Web & FastAPI)
* [`dashboard.py`](dashboard.py): Yerel olarak çalışan 7 sekmeli interaktif Streamlit XAI karar destek dashboard'u.
* [`run_dashboard.bat`](run_dashboard.bat) ve [`run_dashboard.ps1`](run_dashboard.ps1): Dashboard'u Windows CMD ve PowerShell üzerinden tek tıkla başlatan betikler.
* [`api/index.py`](api/index.py): Vercel Serverless uyumlu FastAPI servisi (`/api/health`, `/api/what-if`).
* [`public/index.html`](public/index.html), [`public/app.js`](public/app.js), [`public/favicon.ico`](public/favicon.ico): Vercel üzerinde yayınlanan statik web arayüzü dosyaları.
* [`public/sample_data.json`](public/sample_data.json): Web arayüzü için hızlı açılış örneklem/özet veri dosyası (~7,72 MB).

---

## 4. Veri Seti Dosyaları (`data/` ve `public/data/`)

**Ana veri klasörü (`data/`):**
* **Task Veri Setleri (300.000 kayıt, 38 sütun):** [`data/tasks_dataset.parquet`](data/tasks_dataset.parquet) (19,5 MB), [`data/tasks_dataset.csv`](data/tasks_dataset.csv) (359 MB), [`data/tasks_dataset.jsonl`](data/tasks_dataset.jsonl) (562 MB)
* **Pull Request Veri Setleri (567.195 kayıt, 49 sütun):** [`data/pull_requests_dataset.parquet`](data/pull_requests_dataset.parquet) (72,8 MB), [`data/pull_requests_dataset.csv`](data/pull_requests_dataset.csv) (1,09 GB), [`data/pull_requests_dataset.jsonl`](data/pull_requests_dataset.jsonl) (1,59 GB)
* **Akış ve Özet Veriler:** [`data/velocity_event_stream.jsonl`](data/velocity_event_stream.jsonl) (10.000 olay), [`data/dataset_metadata_5v.json`](data/dataset_metadata_5v.json), [`data/default_dataset.json`](data/default_dataset.json)

**Web arayüzü için senkronize kopyalar (`public/data/`):**
* [`public/data/tasks_dataset.parquet`](public/data/tasks_dataset.parquet)
* [`public/data/pull_requests_dataset.parquet`](public/data/pull_requests_dataset.parquet)
* [`public/data/velocity_event_stream.jsonl`](public/data/velocity_event_stream.jsonl)
* [`public/data/dataset_metadata_5v.json`](public/data/dataset_metadata_5v.json)
* [`public/data/default_dataset.json`](public/data/default_dataset.json)

---

## 5. Spark Analiz Çıktıları (`spark_analysis_results/`)
* [`spark_analysis_results/SPARK_BIGDATA_ANALYSIS_REPORT.md`](spark_analysis_results/SPARK_BIGDATA_ANALYSIS_REPORT.md): Yönetici özeti ve CSV vs. Parquet okuma/sıkıştırma benchmark raporu.
* [`spark_analysis_results/project_risk_metrics.csv`](spark_analysis_results/project_risk_metrics.csv) ve [`spark_analysis_results/project_risk_metrics.parquet`](spark_analysis_results/project_risk_metrics.parquet): Proje bazlı risk, gecikme ve efor sapması metrikleri.
* [`spark_analysis_results/developer_bottlenecks.csv`](spark_analysis_results/developer_bottlenecks.csv): Geliştirici darboğaz ve blocker analizi.
* [`spark_analysis_results/top_risk_tasks_windowed.csv`](spark_analysis_results/top_risk_tasks_windowed.csv): Proje başına en riskli ilk 3 görev (Spark Window analizi).
* [`spark_analysis_results/repository_pr_metrics.csv`](spark_analysis_results/repository_pr_metrics.csv): Depo bazlı PR risk, merge süresi ve CI/CD hata ortalamaları.

---

## 6. Dokümantasyon, Bağımlılık ve Yapılandırma Dosyaları
* [`README.md`](README.md): Proje rehberi, 5V mimarisi, veri sözlüğü ve kullanım komutları.
* [`DISTRIBUTED_BIGDATA_ARCHITECTURE.md`](DISTRIBUTED_BIGDATA_ARCHITECTURE.md): Dağıtık mimari, HDFS replikasyon matematiği ve teknik savunma raporu.
* [`requirements-local.txt`](requirements-local.txt): Yerel geliştirme, Streamlit, PyArrow ve Scikit-Learn bağımlılıkları.
* [`requirements.txt`](requirements.txt): Vercel Serverless API (`fastapi`, `pydantic`) bağımlılıkları.
* [`vercel.json`](vercel.json) ve [`.vercelignore`](.vercelignore): Vercel yönlendirme ve büyük dosyaları dağıtım dışı bırakma ayarları.
* [`.streamlit/config.toml`](.streamlit/config.toml), [`.vscode/settings.json`](.vscode/settings.json), [`.gitignore`](.gitignore): Ortam, tema ve Git yapılandırma dosyaları.


```text
[1. Kurulum]
     │
     ▼
[2. 5V Büyük Veri Üretimi] ──► data/ (CSV, Parquet, JSONL, Metadata)
     │                         public/data/ (Web Senkronizasyonu)
     ▼
[3. 5V Velocity Olay Akışı] ─► velocity_event_stream.jsonl
     │
     ▼
[4. CSV -> Parquet Dönüşüm] ─► %93,49 Sıkıştırma & 129,7x Hız Kazancı
     │
     ▼
[5. HDFS (RF=3) & Dağıtık Küme] ─► 1 NameNode + 3 DataNode, 128 MB Bloklar
     │
     ▼
[6. Apache Spark Analizi] ──► spark_analysis_results/ (Raporlar & Metrikler)
     │
     ▼
[7. XAI Karar Destek & Yayın] ─► Streamlit Dashboard + FastAPI + Vercel Web
```
