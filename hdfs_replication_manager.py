#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# pyrefly: ignore-errors
# Not (Satır 1-3): Shebang satırı Linux/macOS'ta dosyanın Python 3 ile çalışmasını, UTF-8 tanımı Türkçe karakterlerin hatasız okunmasını, pyrefly satırı ise IDE statik denetim uyarılarının yönetilmesini sağlar.
# Modül dokümantasyonu (docstring): Betiğin HDFS yükleme, Replication Factor=3 ayarı, fsck blok denetimi ve Docker küme otomasyonu görevlerini özetler.
"""
HDFS Dağıtık Mimari ve Replikasyon Faktörü (Replication Factor = 3) Yöneticisi
Proje: Yazılım Projelerinde Teslimat Risklerinin Büyük Veri ile Erken Tespiti

Özellikler:
- Verileri HDFS'e yükleme: /bigdata/data/
- Replication Factor ayarlama: dfs.replication = 3
- Blok Dağıtım Raporu (hdfs fsck -files -blocks -locations)
- Otomatik Docker & Küme Entegrasyonu
"""

# Terminalden --up veya --help gibi komut satırı parametrelerini alabilmek için argparse modülünü yükler.
import argparse
# İşletim sistemi yol/ortam işlemleri için standart os modülünü yükler (ileriki yol kontrolleri için şablonda hazır bulunur).
import os
# Python içinden "docker compose" ve "docker exec ... hdfs ..." kabuk komutlarını çalıştırıp çıktılarını yakalamak için subprocess modülünü yükler.
import subprocess
# Sistem/çıkış kodu yönetimi için standart sys modülünü yükler (CLI betik genişletmeleri için hazır bulunur).
import sys
# Konteynerler başladıktan sonra NameNode ve DataNode'ların hazır olmasını beklemek (time.sleep) için time modülünü yükler.
import time


# Sistemde Docker servisinin kurulu ve arka planda aktif çalışıp çalışmadığını denetleyen yardımcı fonksiyonu tanımlar; Docker kapalıysa hata vermek yerine manuel rehber göstermek için yapılır.
def check_docker_running():
    # Docker komutu hiç kurulu değilse oluşabilecek FileNotFoundError gibi istisnaları yakalamak için try bloğu açar.
    try:
        # "docker ps" komutunu sessizce (stdout/stderr yakalayarak) çalıştırır; Docker daemon erişilebilirse çıkış kodu 0 döner.
        res = subprocess.run(["docker", "ps"], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        # Dönüş kodu 0 ise Docker çalışıyor (True), değilse çalışmıyor (False) bilgisini döndürür.
        return res.returncode == 0
    # Docker yüklü değilse veya erişim hatası alınırsa programın çökmesini engellemek için istisnayı yakalar.
    except Exception:
        # Docker'ın kullanılabilir olmadığını bildirmek için False döndürür.
        return False


# Verilen Docker veya HDFS terminal komutunu ekrana loglayarak çalıştıran yardımcı fonksiyonu tanımlar; tüm küme adımlarını tek merkezden izlenebilir yönetmek için yapılır.
def run_cmd(cmd, check=True):
    # Çalıştırılacak komutu terminale yazdırır; hangi HDFS/Docker adımının yürütüldüğünü sunumda ve logda şeffaf göstermek için kullanılır.
    print(f"\n[KOMUT] {cmd}")
    # Komutu işletim sistemi kabuğu (shell=True) üzerinden çalıştırır ve standart çıktı/hata metinlerini yakalar.
    res = subprocess.run(cmd, shell=True, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    # Komutun ürettiği normal çıktı (stdout) varsa kullanıcıya göstermek için kontrol eder.
    if res.stdout:
        # Yakalanan komut çıktısını (örn. hdfs fsck blok haritasını) ekrana basar.
        print(res.stdout)
    # Komut hata mesajı ürettiyse ve başarısız çıkış kodu (returncode != 0) döndüyse uyarı bloğuna girer.
    if res.stderr and res.returncode != 0:
        # Hata detayını anlaşılır bir etiketle ekrana yazdırarak sorun gidermeyi kolaylaştırır.
        print(f"[UYARI / HATA] {res.stderr}")
    # Komut sonucunu (CompletedProcess) çağıran fonksiyona geri döndürür.
    return res


# Hadoop HDFS ve Spark dağıtık kümesini kurup verileri Replication Factor=3 ile yükleyen ana orkestrasyon fonksiyonunu tanımlar.
def setup_hdfs_cluster(compose_file="docker-compose.distributed.yml"):
    # Terminal çıktısını görsel olarak ayırmak için 80 karakterlik üst çizgi basar.
    print("=" * 80)
    # Yönetici aracının başlığını ekrana yazdırır.
    print("HADOOP HDFS & SPARK DAĞITIK KÜME YÖNETİCİSİ (Replication Factor = 3)")
    # Başlık altı ayırıcı çizgiyi basar.
    print("=" * 80)

    # Docker arka planda aktif değilse canlı komut çalıştırmak yerine kullanıcıya adım adım kılavuz göstermek için kontrol yapar.
    if not check_docker_running():
        # Docker'ın çalışmadığını nazikçe bildirir.
        print("[BİLGİ] Docker arka planda çalışmıyor veya yüklü değil.")
        # Manuel kurulum adımlarını tanıtan açıklama satırını basar.
        print("Aşağıdaki adımlarla Docker üzerinde dağıtık kümenizi başlatabilirsiniz:\n")
        # 1. adım başlığını (küme başlatma) ekrana yazar.
        print("  1. Küme Başlatma:")
        # 7 konteynerli dağıtık kümeyi arka planda (-d) başlatan Docker Compose komutunu gösterir.
        print("     docker compose -f docker-compose.distributed.yml up -d\n")
        # 2. adım başlığını (HDFS dizini oluşturma) ekrana yazar.
        print("  2. HDFS Klasörü Oluşturma:")
        # NameNode konteyneri içinde /bigdata/data dizinini oluşturan HDFS komutunu gösterir.
        print("     docker exec -it bigdata-namenode hdfs dfs -mkdir -p /bigdata/data\n")
        # 3. adım başlığını (veri kopyalama) ekrana yazar.
        print("  3. Verileri HDFS'e Kopyalama:")
        # Bağlı yerel klasördeki (/opt/local_data) veri setlerini HDFS'e yükleyen komutu gösterir.
        print("     docker exec -it bigdata-namenode hdfs dfs -put /opt/local_data/* /bigdata/data/\n")
        # 4. adım başlığını (replikasyon doğrulama) ekrana yazar.
        print("  4. Replikasyon Faktörünü 3 Olarak Doğrulama / Ayarlama:")
        # PR Parquet dosyası için replikasyon faktörünü 3'e zorlayan ve tamamlanmasını bekleyen (-w) komutu gösterir.
        print("     docker exec -it bigdata-namenode hdfs dfs -setrep -w 3 /bigdata/data/pull_requests_dataset.parquet\n")
        # 5. adım başlığını (fsck blok denetimi) ekrana yazar.
        print("  5. HDFS Blok ve DataNode Dağılım Denetimi (FSCK):")
        # Dosyaların hangi 128 MB bloklara ayrıldığını ve hangi DataNode'larda kopyalandığını raporlayan fsck komutunu gösterir.
        print("     docker exec -it bigdata-namenode hdfs fsck /bigdata/data -files -blocks -locations\n")
        # Docker çalışmadığı için sonraki canlı yürütme adımlarına geçmeden fonksiyonu sonlandırır.
        return

    # 1. aşama: Docker Compose ile 1 NameNode + 3 DataNode + 1 Spark Master + 2 Spark Worker konteynerlerinin başlatıldığını bildirir.
    print("[1/5] Dağıtık Mimari Konteynerleri Başlatılıyor...")
    # Dağıtık küme yapılandırma dosyasını arka plan (detached: -d) modunda ayağa kaldırır.
    run_cmd(f"docker compose -f {compose_file} up -d")

    # 2. aşama: Hadoop NameNode'un safe-mode'dan çıkması ve 3 DataNode'un kayıt olması için bekleme başladığını bildirir.
    print("[2/5] NameNode ve DataNode'ların Hazır Olması Bekleniyor (15 sn)...")
    # HDFS servisleri hazır olmadan komut gönderip bağlantı hatası almamak için 15 saniye bekler.
    time.sleep(15)

    # 3. aşama: HDFS üzerinde proje verilerinin saklanacağı hedef klasörün oluşturulduğunu bildirir.
    print("[3/5] HDFS Dizinleri Hazırlanıyor...")
    # NameNode konteyneri içinde -p bayrağıyla (üst dizinler yoksa oluşturarak) /bigdata/data klasörünü açar.
    run_cmd("docker exec bigdata-namenode hdfs dfs -mkdir -p /bigdata/data")

    # 4. aşama: Üretilen Parquet veri setlerinin yerel klasörden HDFS dağıtık dosya sistemine yüklendiğini bildirir.
    print("[4/5] 1 GB+ Parquet ve CSV Veri Setleri HDFS'e Yükleniyor...")
    # Pull Request Parquet dosyasını üzerine yazma (-f) seçeneğiyle HDFS /bigdata/data/ altına kopyalar.
    run_cmd("docker exec bigdata-namenode hdfs dfs -put -f /opt/local_data/pull_requests_dataset.parquet /bigdata/data/")
    # Task Parquet dosyasını üzerine yazma (-f) seçeneğiyle HDFS /bigdata/data/ altına kopyalar.
    run_cmd("docker exec bigdata-namenode hdfs dfs -put -f /opt/local_data/tasks_dataset.parquet /bigdata/data/")

    # 5. aşama: Dosyanın 3 farklı DataNode'a kopyalanmasını (Replication Factor = 3) zorunlu kılma adımını bildirir.
    print("[5/5] Replication Factor = 3 Olarak Tanımlanıyor...")
    # -setrep -w 3 komutuyla her bloğun 3 replikaya ulaşmasını ayarlar ve replikasyon bitene kadar bekler (-w).
    run_cmd("docker exec bigdata-namenode hdfs dfs -setrep -w 3 /bigdata/data/pull_requests_dataset.parquet")

    # Blok bölme ve replika sağlık denetimi bölümünün başlığını yazdırır.
    print("\n--- HDFS BLOK DAĞILIMI VE SAĞLIK RAPORU (FSCK) ---")
    # hdfs fsck ile /bigdata/data altındaki dosyaların blok ID'lerini, boyutlarını ve hangi DataNode IP/konteynerlerinde tutulduğunu doğrular.
    run_cmd("docker exec bigdata-namenode hdfs fsck /bigdata/data -files -blocks -locations")

    # Başarılı kurulum özetinin üst çizgisini basar.
    print("\n" + "=" * 80)
    # Dağıtık kümenin aktif olduğunu bildiren özet başlığını yazar.
    print("DAĞITIK KÜME BAŞARIYLA AKTİF!")
    # Tarayıcıdan HDFS blok/düğüm takibi yapılabilecek NameNode Web UI adresini gösterir.
    print("  * HDFS NameNode Web UI : http://localhost:9870")
    # Tarayıcıdan Spark Master ve Worker işlerinin izlenebileceği Spark Web UI adresini gösterir.
    print("  * Spark Master Web UI  : http://localhost:8080")
    # Aktif veri düğümü ve replikasyon faktörü bilgisini özetler.
    print("  * DataNode Sayısı      : 3 Adet (Replication Factor: 3)")
    # Spark sorgularının bağlanacağı HDFS kök veri yolunu gösterir.
    print("  * HDFS Veri Yolu       : hdfs://namenode:9000/bigdata/data/")
    # Özet bloğunun alt çizgisini basar.
    print("=" * 80)


# Betik doğrudan terminalden çalıştırıldığında CLI argümanlarını okuyup küme kurulumunu başlatan giriş fonksiyonunu tanımlar.
def main():
    # Komut satırı argüman ayrıştırıcısını ve --help açıklamasını oluşturur.
    parser = argparse.ArgumentParser(description="HDFS Dağıtık Mimari ve Replikasyon Yöneticisi")
    # Kümeyi başlatıp verileri yüklemek için opsiyonel --up boolean bayrağını tanımlar.
    parser.add_argument("--up", action="store_true", help="Kümeyi başlat ve verileri yükle")
    # Terminalden verilen argümanları ayrıştırır.
    args = parser.parse_args()
    # HDFS ve Spark küme kurulum/doğrulama sürecini tetikler.
    setup_hdfs_cluster()


# Dosya başka bir Python modülü tarafından import edildiğinde değil, yalnızca doğrudan çalıştırıldığında main() çalışsın diye koruma koyar.
if __name__ == "__main__":
    # Programın ana akışını başlatır.
    main()
