# Yazılım Projelerinde Teslimat Risklerinin Büyük Veri (5V) ile Erken Tespiti ve Açıklanabilir Karar Destek Sistemi (XAI)

Bu proje, yazılım geliştirme yaşam döngüsündeki (SDLC) **Görev (Task / Issue)** ve **Kod Birleştirme (Pull Request - PR / CI-CD)** süreçlerinden elde edilen **1 GB+ ölçekli büyük veriyi** kullanarak **teslimat gecikmelerini önceden tahmin etmek**, **Apache Spark ve Hadoop HDFS (Replication Factor = 3)** tabanlı dağıtık mimari üzerinde analiz etmek ve **Açıklanabilir Yapay Zeka (XAI - SHAP/LIME uyumlu)** ile yöneticilere aksiyon alınabilir karar destek önerileri sunmak üzere tasarlanmıştır.

---

## 1. Proje Yapısı ve Modüller

```text
.
├── generate_bigdata.py                  # Bellek dostu (streaming/chunked) 1 GB+ 5V veri üretim motoru & otomatik senkronizasyon
├── csv_to_parquet_converter.py          # Chunk tabanlı CSV -> Snappy Parquet dönüştürücü ve sıkıştırma raporu
├── velocity_stream_simulator.py         # 5V Velocity canlı olay akışı üreticisi (Kafka / Spark Structured Streaming uyumlu)
├── spark_analysis.py                    # Apache Spark (PySpark DataFrame & Spark SQL + Spark-Native Fallback) dağıtık analiz motoru
├── docker-compose.distributed.yml       # Hadoop HDFS (1 NameNode + 3 DataNode, RF=3) & Apache Spark (1 Master + 2 Worker) kümesi
├── hdfs_replication_manager.py          # HDFS küme yönetimi, veri yükleme, dfs.replication=3 ayarı ve fsck blok denetimi
├── distributed_architecture_simulator.py# 128 MB blok bölme, 3 replika dağıtımı, arıza toleransı ve self-healing canlı simülatörü
├── dashboard.py                         # Yerel Streamlit interaktif XAI karar destek dashboard'u (7 sekme)
├── run_dashboard.bat / run_dashboard.ps1# Windows CMD ve PowerShell tek tıkla dashboard başlatıcıları
├── api/index.py                         # Vercel Serverless uyumlu FastAPI sunucusu (/api/health, /api/what-if)
├── public/                              # Vercel Web arayüzü (index.html, app.js, favicon.ico, public/data/)
├── data/                                # 300.000 Task & 567.195 PR (CSV, Parquet, JSONL), akış verisi ve 5V metadata
├── spark_analysis_results/              # Spark analiz çıktıları ve SPARK_BIGDATA_ANALYSIS_REPORT.md
├── DISTRIBUTED_BIGDATA_ARCHITECTURE.md  # Dağıtık mimari, HDFS replikasyon matematiği ve savunma teknik raporu
├── requirements-local.txt               # Yerel geliştirme, Streamlit, PyArrow ve Scikit-Learn bağımlılıkları
├── requirements.txt                     # Vercel Serverless API bağımlılıkları (FastAPI, Pydantic)
├── vercel.json / .vercelignore          # Vercel yönlendirme ve dağıtım hariç tutma yapılandırması
└── README.md
```

---

## 2. Büyük Veri (5V) Mimarisi ve Veri Seti Tasarımı

Üretilen sentetik veri seti, Büyük Veri'nin **5V** kriterlerini doğrudan karşılayacak şekilde 8 kurumsal yazılım projesi, 30 geliştirici ve 12 yazılım bileşeni üzerinden modellenmiştir:

| 5V Boyutu | Projede Karşılığı ve Güncel Metrikler |
| :--- | :--- |
| **1. Volume (Hacim)** | Mevcut veri setinde **300.000 Task** (38 öznitelik) ve bunlarla ilişkili **567.195 Pull Request** (49 öznitelik) olmak üzere format başına **867.195 kayıt**; CSV, JSONL ve Parquet genelinde toplam **2.601.585 satır** + **10.000 akış olayı** yer alır. Tekil `pull_requests_dataset.csv` dosyası **1,09 GB (1.117,71 MB)**, tüm formatların toplam disk hacmi ise **3,67 GB (3.755,88 MB)** boyutundadır. `--target-csv-gb` ve `--num-tasks` parametreleri ile bellek taşması (OOM) olmadan daha büyük ölçeklere doğrusal genişler. |
| **2. Velocity (Hız)** | 2 yıllık milisaniye/saniye hassasiyetli zaman serisi (`created_at`, `updated_at`, `merged_at`), 6 parçalı (chunked) akış üretimi ve gerçek zamanlı CI/CD & PR olay akışı üreten [`velocity_stream_simulator.py`](velocity_stream_simulator.py) (Apache Kafka / Spark Structured Streaming uyumlu). |
| **3. Variety (Çeşitlilik)** | **Yapısal (Structured):** Sayısal efor, story point, gecikme günleri (`CSV`, `Parquet`).<br>**Yarı-Yapısal (Semi-Structured):** Commit zincirleri, değişen dosya listeleri, statik analiz metrikleri (`JSONL`).<br>**Yapısal Olmayan (Unstructured):** Türkçe doğal dil görev açıklamaları, kabul kriterleri, PR inceleme yorumları ve `git diff` kod yamaları. |
| **4. Veracity (Doğruluk)** | Gerçek dünya veri kirliliğini ve ön işleme (preprocessing) başarısını test etmek amacıyla kontrollü veri kusurları (`data_quality_flag`: `Missing_Estimate`, `Outlier_Effort`, `Clock_Skew_Corrected`, `Outlier_Diff_Size`) ve chunk'lar arası doğrulanan Foreign Key bütünlüğü içerir. |
| **5. Value (Değer / XAI)** | Rastgele gürültü yerine **nedensel (causal) yazılım mühendisliği kuralları** içerir: Bağımlılık sayısı, blocker, kapsam kayması (scope creep), PR büyüklüğü, merge çakışması ve CI/CD hataları; görev gecikmesini (`is_delayed` — mevcut veri setinde **%61,12** gecikme oranı), risk skorunu (`delivery_risk_score`) ve **XAI açıklama/aksiyon sütunlarını** doğrudan belirler. |

---

## 3. Veri Seti Dosyaları ve Boyut Özeti (`data/` Klasörü)

| Dosya | Açıklama | Kayıt / Sütun | Boyut |
| :--- | :--- | :--- | :--- |
| `data/tasks_dataset.parquet` | Görev (Task) Veri Seti — Snappy sıkıştırmalı kolon bazlı | 300.000 satır / 38 sütun | **19,49 MB** |
| `data/tasks_dataset.csv` | Görev (Task) Veri Seti — Satır bazlı düz metin | 300.000 satır / 38 sütun | **359,20 MB** (`0,35 GB`) |
| `data/tasks_dataset.jsonl` | Görev (Task) Veri Seti — Yarı yapısal JSON Lines | 300.000 satır / 38 alan | **561,99 MB** (`0,55 GB`) |
| `data/pull_requests_dataset.parquet` | Pull Request (PR) Veri Seti — Snappy sıkıştırmalı | 567.195 satır / 49 sütun | **72,76 MB** (`%93,49` tasarruf) |
| `data/pull_requests_dataset.csv` | Pull Request (PR) Veri Seti — 1 GB+ Büyük Veri CSV | 567.195 satır / 49 sütun | **1.117,71 MB** (`1,09 GB`) |
| `data/pull_requests_dataset.jsonl` | Pull Request (PR) Veri Seti — Yarı yapısal JSON Lines | 567.195 satır / 49 alan | **1.624,74 MB** (`1,59 GB`) |
| `data/velocity_event_stream.jsonl` | Gerçek Zamanlı Olay Akışı (Kafka / Spark Streaming) | 10.000 olay | **3,79 MB** |
| `data/dataset_metadata_5v.json` | 5V hacim, kalite, risk dağılımı ve dosya özet metrikleri | JSON özet | **2,1 KB** |
| `data/default_dataset.json` | Web/Vercel hızlı açılış küresel metrik & örneklem paketi | Küresel özet + örneklem | **~7,72 MB** |

> **İlişkisel Bütünlük (Foreign Key):** `pull_requests_dataset` içindeki `linked_task_issue` sütunu, `tasks_dataset` içindeki `task_id` sütunu ile birebir (1:N) ilişkilidir. `generate_bigdata.py` tamamlandığında Web arayüzü için `public/data/` altındaki Parquet, metadata ve `default_dataset.json` dosyalarını otomatik olarak senkronize eder.

---

## 4. Veri Sözlüğü (Data Dictionary)

### A. Task (Görev) Veri Seti Sütunları (38 Öznitelik)

#### Temel Görev Öznitelikleri (22 Sütun)
1. `task_id`: Her göreve özel benzersiz kimlik numarası (`TASK-100001` vb.)
2. `task_title`: Görevin kısa ve açıklayıcı başlığı
3. `description`: Görevin kapsamını, amacını ve yapılacak işleri açıklayan metin
4. `project`: Görevin bağlı olduğu proje kodu ve adı (`PRJ-FIN`, `PRJ-ECOM`, `PRJ-AI`, `PRJ-CLOUD`, `PRJ-CRM`, `PRJ-HEALTH`, `PRJ-LOG`, `PRJ-SEC`)
5. `task_type`: Görevin türü (`Story`, `Task`, `Bug`, `Improvement`, `Tech Debt`, `Security Fix`, `Spike`, `Sub-task`)
6. `priority`: Görevin öncelik seviyesi (`Critical`, `High`, `Medium`, `Low`)
7. `assignee`: Görevin atandığı sorumlu geliştirici
8. `reporter_created_by`: Görevi oluşturan kullanıcı
9. `status`: Görevin mevcut durumu (`Open`, `To Do`, `In Progress`, `Code Review`, `Test`, `Blocked`, `Done`)
10. `start_date`: Görevin planlanan başlangıç tarihi
11. `due_date`: Görevin tamamlanması için hedeflenen son tarih
12. `acceptance_criteria`: Görevin tamamlanmış sayılması için karşılanması gereken koşullar
13. `attachment_link`: Görevle ilişkili dosya, doküman, tasarım veya bağlantılar
14. `sprint_iteration`: Görevin dahil olduğu sprint dönemi (`2025-2026 Sprint-01` .. `Sprint-36`)
15. `epic_parent_task`: Görevin bağlı olduğu üst görev / Epic kimliği
16. `estimated_effort_hours`: Tahmin edilen çalışma süresi (saat)
17. `story_points`: Görevin göreceli karmaşıklık puanı (`1, 2, 3, 5, 8, 13, 21`)
18. `labels_tags`: Görevi kategorize etmek için kullanılan etiketler
19. `component_module`: İlişkili yazılım bileşeni (`Backend`, `Frontend`, `API Gateway`, `Database`, `DevOps & CI/CD`, vb.)
20. `environment`: Görevin geçerli olduğu ortam (`Development`, `Test`, `Staging`, `Production`)
21. `dependencies`: Ön koşul oluşturan diğer görev kimlikleri
22. `watchers_followers`: Görevdeki gelişmeleri takip eden kullanıcılar

#### 5V, Teslimat Riski ve XAI Karar Destek Öznitelikleri (16 Ek Sütun)
23. `created_at`: Görev oluşturulma zaman damgası
24. `actual_start_date`: Gerçekleşen başlangıç tarihi
25. `actual_end_date`: Gerçekleşen bitiş tarihi
26. `actual_effort_hours`: Gerçekleşen çalışma süresi (saat)
27. `effort_variance_ratio`: Efor sapma oranı `(actual - estimated) / estimated`
28. `delay_days`: Teslimat gecikme süresi (gün)
29. `is_delayed`: **Hedef Değişken 1 (Binary Classification)** — Görev gecikti mi? (`1`: Evet, `0`: Hayır)
30. `reopen_count`: Görevin testten/incelemeden geri dönme sayısı
31. `blocker_count`: Görev sürecinde karşılaşılan blokaj/engel sayısı
32. `requirement_change_count`: Kapsam/gereksinim değişikliği sayısı (Scope Creep)
33. `linked_pr_count`: Göreve bağlı açılan toplam PR sayısı
34. `delivery_risk_score`: **Hedef Değişken 2 (Regression)** — `0-100` arası teslimat risk skoru
35. `delivery_risk_level`: **Hedef Değişken 3 (Multi-class)** — Risk sınıfı (`Low`, `Medium`, `High`, `Critical`)
36. `xai_primary_risk_factors`: **XAI Açıklaması** — Riski tetikleyen en önemli nedenler ve katkı yüzdeleri
37. `xai_recommended_actions`: **Karar Destek Önerisi** — Gecikmeyi önlemek için önerilen somut yönetim aksiyonu
38. `data_quality_flag`: **5V Veracity Bayrağı** — Veri kalitesi etiketi (`Clean`, `Missing_Estimate`, `Outlier_Effort`, `Clock_Skew_Corrected`)

---

### B. Pull Request (PR) Veri Seti Sütunları (49 Öznitelik)

#### Temel PR Öznitelikleri (36 Sütun)
1. `pr_id`: Pull Request benzersiz kimlik numarası (`PR-200001` vb.)
2. `pr_title`: Yapılan değişikliği özetleyen başlık
3. `pr_description`: Değişikliğin amacını, kapsamını ve yapılan işlemleri açıklayan metin
4. `repository`: Değişikliğin yapıldığı kod deposu
5. `source_branch`: Değişikliklerin gönderildiği kaynak branch
6. `target_branch`: Değişikliklerin birleştirileceği hedef branch (`main`, `develop`, `release/v2.4`, `staging`)
7. `linked_task_issue`: PR ile ilişkili Task ID (`tasks_dataset.task_id` referansı)
8. `pr_author_created_by`: PR'ı oluşturan geliştirici
9. `reviewers`: Kod incelemesini yapan kişiler
10. `assignee`: PR sürecinin takibinden sorumlu kişi
11. `status`: PR durumu (`Draft`, `Open`, `In Review`, `Approved`, `Changes Requested`, `Merged`, `Closed`)
12. `created_at`: PR oluşturulma tarihi ve saati
13. `updated_at`: PR son güncellenme tarihi ve saati
14. `changed_files`: Değiştirilen dosyaların listesi
15. `commits`: PR'a dahil edilen commit kayıtları ve özetleri
16. `diff_code_changes`: Kaynak ve hedef branch arasındaki kod değişiklikleri (`git diff` yaması)
17. `review_comments`: Reviewer'ların kod üzerindeki yorumları ve geri bildirimleri
18. `approval_status`: Gerekli kod inceleme onaylarının durumu
19. `merge_strategy`: Birleştirme yöntemi (`Squash and Merge`, `Merge Commit`, `Rebase and Merge`)
20. `merge_conflicts`: Birleştirme sırasında oluşan çakışmalar ve çözüm durumu
21. `build_status`: Otomatik build işleminin sonucu (`Success`, `Failed`, `Unstable`)
22. `test_status`: Otomatik testlerin ve kapsama oranının sonucu
23. `code_quality_static_analysis`: SonarQube kod kalitesi, lint ve statik analiz sonuçları
24. `security_scan_status`: Güvenlik taramalarının (SAST/Dependency) sonucu
25. `pipeline_status`: CI/CD süreçlerinin genel durumu
26. `merge_requirements`: Birleştirme için gereken koşullar
27. `merge_permission`: PR'ı birleştirme yetkisine sahip roller
28. `merged_by`: PR'ı birleştiren kullanıcı
29. `merged_at`: Birleştirme tarihi ve saati
30. `closed_by`: Birleştirilmeden kapatılan PR'ı kapatan kullanıcı
31. `closed_at`: PR kapatılma tarihi ve saati
32. `labels_tags`: PR etiketleri
33. `milestone_release`: İlişkili kilometre taşı veya sürüm (`v2.1.0-release` vb.)
34. `linked_documentation`: İlişkili teknik dokümantasyon (ADR/Confluence) bağlantısı
35. `deployment_status`: İlgili ortama dağıtım durumu (`Deployed to Production`, `Canary Rollout`, `Rolled Back`, vb.)
36. `rollback_plan`: Sorun yaşanması durumunda geri dönüş planı

#### 5V, PR Entegrasyon Riski ve XAI Öznitelikleri (13 Ek Sütun)
37. `lines_added`: Eklenen kod satırı sayısı
38. `lines_deleted`: Silinen kod satırı sayısı
39. `changed_files_count`: Değiştirilen toplam dosya sayısı
40. `commit_count`: PR içindeki toplam commit sayısı
41. `review_iteration_count`: Kaç tur kod inceleme/revizyon döngüsü yaşandığı
42. `time_to_first_review_hours`: İlk incelemeye kadar geçen süre (saat)
43. `time_to_merge_hours`: PR açılışından birleştirmeye kadar geçen toplam süre (saat)
44. `ci_failure_count`: CI/CD pipeline kırılma/hata sayısı
45. `pr_risk_score`: `0-100` arası PR entegrasyon ve teslimat risk skoru
46. `pr_risk_level`: PR risk seviyesi (`Low`, `Medium`, `High`, `Critical`)
47. `xai_pr_risk_factors`: PR özelinde açıklanabilir risk faktörleri
48. `xai_pr_recommended_actions`: PR darboğazını çözmek için karar destek önerisi
49. `data_quality_flag`: 5V Veracity veri kalitesi bayrağı

---

## 5. Kurulum ve Çalıştırma Komutları

### A. Bağımlılıkların Kurulumu

```powershell
# Yerel geliştirme, Büyük Veri üretimi, Parquet, ML ve Streamlit Dashboard için:
pip install -r requirements-local.txt

# (Opsiyonel) Gerçek PySpark JVM yürütmesi için:
pip install pyspark
```

> **Not:** [`requirements.txt`](requirements.txt) yalnızca Vercel Serverless API (`fastapi`, `pydantic`) içindir. Yerel analiz ve dashboard için [`requirements-local.txt`](requirements-local.txt) kullanılmalıdır.

### B. 1 GB+ Büyük Veri Üretimi ve Akış Simülasyonu

```powershell
# 1 GB+ PR CSV hedefiyle bellek dostu (chunked) veri seti üret ve public/data ile senkronize et:
python generate_bigdata.py --target-csv-gb 1.0 --chunk-size 50000 --output-dir data

# Belirli görev sayısı ile ölçekleme (örn. 500.000 Task):
python generate_bigdata.py --num-tasks 500000 --chunk-size 50000 --output-dir data

# Hem Tasks CSV hem PR CSV dosyasının ayrı ayrı 1 GB+ olmasını sağlamak için:
python generate_bigdata.py --target-csv-gb 1.0 --scale-both-csv --output-dir data

# Gerçek zamanlı akış (5V Velocity) olayları üretme:
python velocity_stream_simulator.py --events 10000 --output data/velocity_event_stream.jsonl

# Saniyede 200 olay hızında canlı akış simülasyonu:
python velocity_stream_simulator.py --events 10000 --eps 200 --output data/live_stream.jsonl
```

### C. CSV -> Parquet Dönüşümü, Spark Analizi ve Dağıtık Küme

```powershell
# CSV dosyalarını Snappy sıkıştırmalı Parquet formatına dönüştürme:
python csv_to_parquet_converter.py --all

# Apache Spark dağıtık veri analizi ve benchmark raporu üretimi:
python spark_analysis.py --data-dir data --output-dir spark_analysis_results

# Hadoop HDFS (Replication Factor = 3) & Spark kümesini Docker ile başlatma:
docker compose -f docker-compose.distributed.yml up -d

# Verileri HDFS'e (/bigdata/data/) yükleme, replikasyonu 3 yapma ve FSCK denetimi:
python hdfs_replication_manager.py

# 128 MB blok bölme, 3 replika dağıtımı ve canlı arıza toleransı simülasyonu:
python distributed_architecture_simulator.py
```

---

## 6. Büyük Veri Dağıtık Mimarisi ve Apache Spark Analizi (Replication Factor = 3)

Büyük veri ölçeği ve dağıtık mimari kriterleri kapsamında 4 ana katman projeye entegre edilmiştir:

### 1. Hacim Genişletme (1 GB+ CSV Veri Seti)
- [`generate_bigdata.py`](generate_bigdata.py) bellek dostu (streaming/chunked) mimariyle çalışarak sabit düşük RAM kullanımıyla GB ölçeğinde veri üretir.
- Üretilen güncel veri seti: **300.000 Task** (`359,20 MB` CSV) ve **567.195 Pull Request** (`1.117,71 MB` / `1,09 GB` CSV) — toplam **1.476,91 MB (~1,44 GB) CSV** ve tüm formatlar genelinde **3,67 GB** hacim.

### 2. Parquet Sütun Bazlı Depolama ve Sıkıştırma ([`csv_to_parquet_converter.py`](csv_to_parquet_converter.py))
- Satır bazlı CSV dosyaları Snappy sıkıştırmalı sütun bazlı Parquet formatına dönüştürülür.
- **Ölçülen Benchmark Sonucu:** `1.117,71 MB` (`1,09 GB`) boyutundaki `pull_requests_dataset.csv`, yalnızca **`72,76 MB`** Parquet boyutuna inerek **%93,49 disk tasarrufu** sağlar; sütun bazlı okuma (projection) hızı CSV'ye kıyasla **129,7x kat** daha hızlıdır.

### 3. Apache Spark ile Dağıtık Analiz ([`spark_analysis.py`](spark_analysis.py))
- Öncelikle **PySpark JVM (`SparkSession`, DataFrame API, Spark SQL, Window API)** ile çalışır; Java/PySpark bulunmayan ortamlarda aynı sorguları yürüten **Spark-Native Vectorized Fallback Motoru** otomatik devreye girer.
- Üretilen çıktılar [`spark_analysis_results/`](spark_analysis_results/) klasörüne kaydedilir:
  - [`SPARK_BIGDATA_ANALYSIS_REPORT.md`](spark_analysis_results/SPARK_BIGDATA_ANALYSIS_REPORT.md): Yönetici özet raporu ve CSV vs Parquet benchmark tablosu
  - `project_risk_metrics.csv` / `.parquet`: Proje bazlı risk skorları, kritik görev sayıları, gecikme oranları ve efor sapmaları
  - `developer_bottlenecks.csv`: En yüksek gecikme oranına ve blocker yüküne sahip geliştirici darboğazları
  - `top_risk_tasks_windowed.csv`: Spark Window (`row_number() over partitionBy(project)`) ile proje başına en riskli ilk 3 görev
  - `repository_pr_metrics.csv`: Depo bazında PR riski, merge süresi, kod değişim hacmi ve CI/CD hata ortalamaları

### 4. Hadoop HDFS & Spark Dağıtık Kümesi ([`docker-compose.distributed.yml`](docker-compose.distributed.yml))
- **Hadoop HDFS Kümesi:** 1 NameNode (`http://localhost:9870`, RPC `9000`) + 3 bağımsız DataNode (`bigdata-datanode-1`, `bigdata-datanode-2`, `bigdata-datanode-3`).
- **Apache Spark Kümesi:** 1 Spark Master (`http://localhost:8080`, RPC `7077`) + 2 Spark Worker (`8081`, `8082`; her biri 2 CPU çekirdeği, 2 GB RAM).
- **Replication Factor = 3:** Her `128 MB`'lık HDFS bloğu (`dfs.blocksize = 134217728`) 3 farklı DataNode üzerine kopyalanır (`dfs.replication = 3`). Kümede aynı anda 2 DataNode çökse dahi veri kaybı yaşanmaz.
- **Yönetim & Simülasyon Araçları:** [`hdfs_replication_manager.py`](hdfs_replication_manager.py) HDFS yükleme ve `fsck` doğrulamasını yönetir; [`distributed_architecture_simulator.py`](distributed_architecture_simulator.py) 128 MB blok bölme, 3 replika haritası, arıza toleransı ve self-healing sürecini terminalde canlı simüle eder.
- Detaylı akademik ve mimari teknik rapor: [`DISTRIBUTED_BIGDATA_ARCHITECTURE.md`](DISTRIBUTED_BIGDATA_ARCHITECTURE.md)

---

## 7. Erken Risk Tespiti ve Açıklanabilir Karar Destek Sistemi (XAI) Dashboard'u

Görev (Task) ve Pull Request (PR) veri setlerini inceleyerek teslimat gecikmelerini erken aşamada tahmin eden ve yöneticilere açıklanabilir karar destek önerileri sunan interaktif Streamlit dashboard'unu başlatmak için:

```powershell
# Windows CMD tek tıkla başlatma (tarayıcıyı http://localhost:8501 adresinde açar):
.\run_dashboard.bat

# Windows PowerShell ile başlatma:
.\run_dashboard.ps1

# Doğrudan Streamlit komutu ile:
py -m streamlit run dashboard.py --server.headless true
```

### A. Sadeleştirilmiş Sol Menü (Sidebar) & 4 Özet KPI Kartı
- **Hızlı Filtreler:** Tek seçimli açılır listelerle *Görev Durumu* (`Tüm Görevler`, `Sadece Açık Görevler`, `Sadece Tamamlanan Görevler`), *Proje*, *Risk Seviyesi* (`Critical`, `High`, `Medium`, `Low`) ve *Yazılım Modülü (`Component`)* filtreleme.
- **🧹 Otomatik Veri Temizleme (Veracity Toggle):** Tek tıkla eksik efor tahminlerini (`Missing_Estimate`) doldurma ve aykırı değerleri (`Outlier_Effort` / `Outlier_Diff_Size`) düzeltme.
- **📂 Başka Veri Seti Yükle (Daraltılabilir Panel):** Açılır-kapanır kutu içinde `.parquet`, `.csv` ve `.jsonl` formatlarında özel Task ve PR dosyaları yükleme.
- **📥 Hızlı Rapor İndir:** Sol menü altından doğrudan `.CSV` (Sekme 6 ve Web arayüzünde ek olarak `.JSON`) formatında karar destek raporu dışa aktarma.
- **4 Renk Kodlu KPI Kartı:**
  1. **📋 İncelenen Görev & PR:** Filtrelenen görev ve bağlı Pull Request sayısı.
  2. **🚨 Acil Müdahale Bekleyen:** Henüz tamamlanmamış (`status != Done`) ve yüksek riskli (`>= 50`) açık görev sayısı.
  3. **🎯 Ortalama Risk Skoru:** Görev planlama (`%62`) ve PR entegrasyon (`%38`) ağırlıklı bileşik risk ortalaması (`0-100`).
  4. **⏳ Teslimat Gecikme Oranı:** Geciken görevlerin yüzdesi ve ortalama gün sapması.

### B. Dashboard'da Yer Alan 7 Ana Sekme

#### 📡 1. Erken Uyarı & Genel Bakış (`Sekme 1`)
- **🚨 Acil Müdahale Bekleyen Görevler Tablosu:** En kritik sütunlarla (*Görev, Proje & Modül, Sorumlu & Teslim, Erken Risk Skoru, Neden Riskli? (XAI Özeti), Önerilen Müdahale*) özetlenir ve 2. sekmedeki görev müfettişiyle entegredir.
- **📊 Projelere Göre Risk Dağılımı & 📈 Sprint Bazlı Risk Eğilimi:** Proje bazlı risk yükünü ve sprint dönemlerindeki gecikme trendini yan yana iki grafikle sunar.
- **🔥 Proje x Yazılım Modülü Risk Isı Haritası (Heatmap):** İsteğe bağlı açılır (`expander` / `details`) panel içinde sunulur.

#### 🔍 2. Görev & PR Müfettişi — Neden Riskli? (`Sekme 2`)
Seçilen veya ID ile aranan (`TASK-100001` vb.) tek bir görevin neden riskli olduğunu adım adım açıklar:
- **1. Neden Bu Görev Riskli? (XAI Teşhisi)** ve **2. Ne Yapılmalı? (Karar Destek Önerisi)** kartları.
- **📊 Risk Puanını Artıran ve Azaltan Faktörler:** Yerel öznitelik katkılarını kırmızı (`+` risk artırıcı) ve yeşil (`-` risk azaltıcı) çubuklarla gösterir.
- **📋 Görev Planlama Özeti & Bağlı PR Kartları:** Göreve bağlı PR'ları özet rozetlerle listeler; uzun `git diff` kod yamaları varsayılan olarak gizlidir ve tıklandığında açılır.

#### 🎛️ 3. What-If (Müdahale) Karar Simülatörü (`Sekme 3`)
- **Hızlı Senaryo Butonları:** *"✨ Blocker & Engelleri Sıfırla"*, *"✂️ Görevi Küçült (5 SP & PR Küçült)"* ve *"🔧 Conflict & CI Hatalarını Çöz"* butonlarıyla tek tıkla müdahale testi.
- **Canlı Sonuç Kartları & Reçete:** *Yeni Bileşik Risk Skoru*, *Yeni Gecikme Olasılığı*, *Tahmini Gecikme Süresi* ve *Simülasyon Karar Reçetesi* anlık güncellenir.
- **3 Sütunlu Kontroller:** *1️⃣ Görev Kapsamı & Planlama*, *2️⃣ Süreç Engelleri (Darboğazlar)* ve *3️⃣ PR & CI/CD Kalitesi* kaydırıcıları.

#### 🔀 4. PR & Ekip İş Yükü Analizi (`Sekme 4`)
- **4 PR Özet Kartı:** Toplam PR, Merge Çakışması Oranı, Ortalama Birleştirme Süresi ve CI/CD Hata Oranı.
- **⚔️ Merge Çakışmasının Süreye Etkisi & 🛡️ Güvenlik Taraması (SAST/CVE) Grafikleri.**
- **👨‍💻 Geliştirici İş Yükü ve Risk Dağılımı Tablosu:** Ekip üyelerinin açık görev, yüksek riskli iş ve PR conflict yükünü karşılaştırır.

#### 🤖 5. Yapay Zeka (XAI) & Veri Kalitesi (`Sekme 5`)
- **ML Model Performansı & Küresel XAI:** `RandomForestClassifier` modelinin **ROC-AUC**, **Accuracy**, **F1**, **Precision**, **Recall** skorları, **Küresel XAI Öznitelik Önemi Grafiği** ve **Confusion Matrix** özeti.
- **🧹 5V Veracity & ⚡ 5V Velocity:** Task ve PR veri kalitesi (`data_quality_flag`) dağılımları ve açılır panelde canlı olay akışı (`velocity_event_stream.jsonl`) kayıtları.

#### 📥 6. Aksiyon Planı & Rapor İndir (`Sekme 6`)
- **🎯 Önerilen Müdahale Aksiyonlarına Göre Görev Özeti:** Hangi karar destek aksiyonunun kaç açık ve toplam görev için önerildiğini ortalama risk skoruyla gruplayarak gösterir.
- **📊 CSV ve 📄 JSON Rapor İndirme:** Seçili filtrelere göre en yüksek riskli görevlerin ve XAI aksiyon önerilerinin listesini yönetim toplantıları veya Jira/DevOps entegrasyonu için dışa aktarır ve ilk 50 kaydın önizlemesini sunar.

#### 🗂️ 7. Tüm Task & PR Veri Gezgini (`Sekme 7`)
Yüz binlerce kaydı belleği yormadan aramak, filtrelemek ve tek tek incelemek için geliştirilmiş veri keşif motoru:
- **📋 Görevler (Tasks) ve 🔀 Pull Requestler (PRs) İkili Modu.**
- **🔎 Akıllı Çok Boyutlu Arama:** ID (`TASK-100005`, `PR-200012`), başlık, sorumlu, modül, bağlı görev kimliği, merge conflict, güvenlik durumu ve XAI risk nedenleri üzerinde serbest metin araması.
- **🎯 Dinamik Durum, Risk Filtreleri, Çoklu Sıralama ve Sayfalama (25 / 50 / 100 / 250).**
- **🔍 Seçili Kayıt Tam Detay Kartı:** Görev açıklamaları, kabul kriterleri, bağımlılıklar, PR inceleme yorumları, XAI teşhisleri ve açılır-kapanır `git diff` önizlemesi.

---

## 8. Web Uygulaması, FastAPI ve Vercel Dağıtımı (Serverless & Edge CDN)

Proje, yerel **Streamlit (`dashboard.py`)** arayüzüne ek olarak aynı 7 sekmeli deneyimi sunan **Vercel Serverless + Statik Web (`public/` + `api/index.py`)** mimarisiyle yapılandırılmıştır:

- **[`vercel.json`](vercel.json) & [`.vercelignore`](.vercelignore):** `/api/*` isteklerini Python FastAPI sunucusuna ([`api/index.py`](api/index.py)), ana arayüzü ise [`public/index.html`](public/index.html) ve [`public/app.js`](public/app.js) dosyalarına yönlendirir. Büyük `.csv` ve `tasks/pull_requests_dataset.jsonl` dosyaları `.vercelignore` ile dağıtım paketinden hariç tutulur.
- **FastAPI Uç Noktaları ([`api/index.py`](api/index.py)):**
  - `GET /api/health` — Servis sağlık kontrolü
  - `POST /api/what-if` — Karşı-olgusal (Counterfactual / What-If) XAI risk ve gecikme simülasyonu
  - Yerel test için: `uvicorn api.index:app --reload --port 8000`
- **Hızlı Açılış & İstemci Tarafı Büyük Veri Motoru:** Web arayüzü ilk açılışta anında yüklenme için `default_dataset.json` (300.000 Görev / 567.195 PR küresel metrikleri + temsili örneklem) paketini okur; JSON yoksa doğrudan `hyparquet` + `hyparquet-compressors` ile `tasks_dataset.parquet` ve `pull_requests_dataset.parquet` dosyalarını tarayıcıda işler. Ayrıca kullanıcılar `.parquet`, `.csv` ve `.jsonl` dosyalarını doğrudan tarayıcıdan yükleyebilir.

### Vercel'e Yayınlama Adımları
1. Projeyi GitHub deponuza gönderin ve [vercel.com/new](https://vercel.com/new) üzerinden depoyu içe aktarıp **Deploy** butonuna basın.
2. Veya terminalden Vercel CLI ile doğrudan yayınlayın:
   ```powershell
   npx vercel --prod
   ```
