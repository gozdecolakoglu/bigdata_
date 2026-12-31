#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# pyrefly: ignore-errors
# Not (Satır 1-3): Shebang satırı Linux/macOS'ta Python 3 ile çalışmayı, UTF-8 tanımı Türkçe karakterleri, pyrefly satırı ise üçüncü parti kütüphane (pandas/pyarrow) IDE tip denetleyici uyarılarını yönetir.
# Modül dokümantasyonu (docstring): Betiğin amacını ve temel özelliklerini (chunk okuma, Snappy sıkıştırma, kıyaslama) belgeler.
"""
Büyük Veri CSV -> Parquet Yüksek Hızlı Dönüştürücü ve Sıkıştırma Analizi
Proje: Yazılım Projelerinde Teslimat Risklerinin Büyük Veri ile Erken Tespiti

Özellikler:
- Bellek Dostu (Chunk/Streaming) okuma ile GB'larca CSV'yi OOM olmadan Parquet'e dönüştürür.
- Snappy kolon bazlı sıkıştırma (Snappy Compression).
- CSV vs Parquet dosya boyutu, disk tasarrufu ve okuma performansı karşılaştırması.
"""

# Komut satırı argümanlarını (--csv, --all vb.) ayrıştırmak için argparse modülünü yükler; kodu değiştirmeden terminalden parametre verebilmek için yapılır.
import argparse
# Dosya varlığı, yol birleştirme, silme ve dosya boyutu (byte) okuma işlemleri için os modülünü yükler.
import os
# Opsiyonel (None alabilen) parametre tiplerini (Optional[str]) doğru tanımlayarak tip denetleyici (Pylance/Pyrefly) hatalarını önlemek için typing modülünden Optional'ı yükler.
from typing import Optional
# İşlem süresini saniye cinsinden ölçüp benchmark raporu çıkarmak için time modülünü yükler.
import time
# Büyük CSV dosyasını tek seferde RAM'e almadan parça parça (chunksize) okumak için Pandas kütüphanesini yükler.
import pandas as pd
# Pandas tablolarını sütun bazlı Apache Arrow bellek yapısına çevirmek için PyArrow kütüphanesini yükler.
import pyarrow as pa
# Sütun bazlı Parquet dosyasını Snappy sıkıştırmayla parça parça (streaming) diske yazmak için pyarrow.parquet modülünü yükler.
import pyarrow.parquet as pq


# Ana dönüşüm fonksiyonunu tanımlar; hem tekil hem toplu (--all) çalışmada yeniden kullanılabilmesi için varsayılan 100.000 satır/chunk ve Snappy parametreleriyle kurgulanır.
def convert_csv_to_parquet(csv_path: str, parquet_path: Optional[str] = None, chunksize: int = 100000, compression: str = "snappy"):
    # Kaynak CSV dosyasının diskte var olup olmadığını kontrol eder; dosya yoksa programın çökmesini (FileNotFoundError) önlemek için yapılır.
    if not os.path.exists(csv_path):
        # Dosya bulunamadığında kullanıcıya anlaşılır bir hata mesajı basar.
        print(f"[HATA] CSV dosyası bulunamadı: {csv_path}")
        # Olmayan dosya üzerinde devam edilmesini engellemek için fonksiyonu None döndürerek sonlandırır.
        return None

    # Kullanıcı hedef Parquet dosya yolu vermediyse otomatik yol üretmek için kontrol yapar.
    if parquet_path is None:
        # CSV dosya yolunu taban ad ve uzantı olarak ikiye ayırır; aynı isimle yeni uzantı oluşturabilmek için yapılır.
        base, _ = os.path.splitext(csv_path)
        # Hedef dosya yolunu aynı klasörde ".parquet" uzantılı olacak şekilde oluşturur.
        parquet_path = base + ".parquet"

    # Terminal çıktısında görsel ayrım sağlamak için 75 adet "=" karakteriyle üst çizgi basar.
    print(f"\n{'='*75}")
    # Dönüşüm işleminin başladığını kullanıcıya bildiren başlığı yazdırır.
    print(f"CSV -> PARQUET DÖNÜŞTÜRÜCÜ BAŞLATILIYOR")
    # Kaynak CSV dosyasının tam (mutlak) disk yolunu doğrulama amacıyla ekrana yazar.
    print(f"Kaynak CSV       : {os.path.abspath(csv_path)}")
    # Oluşturulacak hedef Parquet dosyasının tam disk yolunu ekrana yazar.
    print(f"Hedef Parquet    : {os.path.abspath(parquet_path)}")
    # Kullanılan sıkıştırma algoritmasını (örn. SNAPPY) büyük harfle loglar.
    print(f"Sıkıştırma Tipi  : {compression.upper()}")
    # Bellek kontrolü için her adımda okunacak satır sayısını binlik ayraçla ekrana yazar.
    print(f"Chunk Boyutu     : {chunksize:,} satır")
    # Başlangıç bilgi bloğunu kapatan alt çizgiyi basar.
    print(f"{'='*75}")

    # İşlemin başlangıç zaman damgasını alır; toplam dönüşüm süresini ölçmek için yapılır.
    t0 = time.time()
    # Orijinal CSV dosyasının boyutunu byte cinsinden okur; sonradan kesin sıkıştırma oranını hesaplamak için kullanılır.
    csv_size_bytes = os.path.getsize(csv_path)
    # CSV boyutunu raporda okunabilir olması için Megabyte (MB) birimine çevirir.
    csv_size_mb = csv_size_bytes / (1024 * 1024)
    # 1 GB+ büyük veri ölçeğini göstermek için CSV boyutunu Gigabyte (GB) birimine çevirir.
    csv_size_gb = csv_size_bytes / (1024 * 1024 * 1024)

    # Hedef konumda önceden kalmış bir Parquet dosyası var mı diye kontrol eder; eski verinin üzerine bozuk yazılmasını önler.
    if os.path.exists(parquet_path):
        # Silme sırasında olası dosya kilidi/izin hatasına karşı korumalı blok açar.
        try:
            # Temiz bir sıfırdan dönüşüm sağlamak için mevcut eski Parquet dosyasını siler.
            os.remove(parquet_path)
        # Dosya silinemezse programın erken çökmesini engellemek için istisnayı yakalar.
        except Exception:
            # Hata durumunda sessizce devam eder.
            pass

    # Parquet yazıcı nesnesini başlangıçta boş tanımlar; şema ilk chunk okunduğunda netleşeceği için döngü içinde başlatılacaktır.
    writer = None
    # Dönüştürülen toplam satır sayısını takip etmek için sayacı sıfırlar.
    total_rows = 0
    # İşlenen parça (chunk) numarasını takip etmek için sayacı sıfırlar.
    chunk_idx = 0

    # Döngü sırasında hata oluşsa bile Parquet dosyasının güvenli kapatılmasını (finally) garanti etmek için try bloğu açar.
    try:
        # CSV'yi tek seferde RAM'e yüklemeden chunksize (100.000) satırlık parçalar halinde okur; OOM (bellek taşması) koruması ve tutarlı tip çıkarımı (low_memory=False) için yapılır.
        for chunk in pd.read_csv(csv_path, chunksize=chunksize, low_memory=False):
            # Her yeni parçada chunk sayacını 1 artırır.
            chunk_idx += 1
            # Pandas parçasını Apache Arrow sütun tablosuna dönüştürür; preserve_index=False ile gereksiz Pandas satır indeksi sütunu elenir.
            table = pa.Table.from_pandas(chunk, preserve_index=False)
            # Yazıcı henüz oluşturulmadıysa (yalnızca ilk chunk'ta) ParquetWriter nesnesini başlatmak için kontrol eder.
            if writer is None:
                # İlk parçanın sütun şeması (table.schema) ve seçili sıkıştırma (Snappy) ile Parquet yazıcı akışını açar.
                writer = pq.ParquetWriter(parquet_path, table.schema, compression=compression)
            # O anki Arrow tablosunu Snappy ile sıkıştırıp tek bir Parquet dosyasına yeni bir row group olarak doğrudan diske yazar.
            writer.write_table(table)
            # Toplam işlenen satır sayısına bu parçadaki satır adedini ekler.
            total_rows += len(chunk)
            # Büyük veri dönüşümü sürerken işlemin donmadığını göstermek için anlık chunk ilerlemesini ekrana basar.
            print(f"  -> Chunk #{chunk_idx}: {len(chunk):,} satır işlendi. Toplam: {total_rows:,} satır")
    # Döngü normal bitse de hata alsa da kaynakları temizlemek için mutlaka çalışacak bloğu başlatır.
    finally:
        # Yazıcı nesnesi oluşturulduysa kapatma kontrolü yapar.
        if writer:
            # Parquet dosyasının şema ve blok indekslerini içeren footer metadata'sını dosyanın sonuna yazıp akışı kapatır (kapatılmazsa dosya bozuk olur).
            writer.close()

    # Bitiş zamanından başlangıç zamanını çıkararak toplam dönüşüm süresini saniye cinsinden hesaplar.
    elapsed = time.time() - t0
    # Oluşturulan Parquet dosyasının disk boyutunu byte cinsinden ölçer.
    parquet_size_bytes = os.path.getsize(parquet_path)
    # Raporlama için Parquet boyutunu Megabyte (MB) birimine çevirir.
    parquet_size_mb = parquet_size_bytes / (1024 * 1024)
    # Raporlama için Parquet boyutunu Gigabyte (GB) birimine çevirir.
    parquet_size_gb = parquet_size_bytes / (1024 * 1024 * 1024)
    # Disk alanı tasarruf yüzdesini hesaplar; max(1, csv_size_bytes) ifadesi boş dosyada sıfıra bölme hatasını önlemek için kullanılır.
    compression_ratio = (1.0 - (parquet_size_bytes / max(1, csv_size_bytes))) * 100.0

    # Özet rapor için üst ayrım çizgisini yazdırır.
    print(f"\n{'='*75}")
    # Dönüşüm ve sıkıştırma raporunun başlığını yazdırır.
    print(f"DÖNÜŞÜM VE SIKIŞTIRMA RAPORU")
    # Başlık altı ayrım çizgisini yazdırır.
    print(f"{'='*75}")
    # Toplam dönüştürülen kayıt sayısını binlik ayraçla ekrana yazar.
    print(f"Toplam Satır Sayısı  : {total_rows:,}")
    # Toplam geçen işlem süresini iki ondalık hassasiyetle ekrana yazar.
    print(f"İşlem Süresi         : {elapsed:.2f} saniye")
    # Kıyaslama için orijinal CSV boyutunu MB ve GB cinsinden ekrana yazar.
    print(f"Orijinal CSV Boyutu  : {csv_size_mb:.2f} MB ({csv_size_gb:.3f} GB)")
    # Sıkıştırma sonrası oluşan Parquet boyutunu MB ve GB cinsinden ekrana yazar.
    print(f"Parquet Boyutu       : {parquet_size_mb:.2f} MB ({parquet_size_gb:.3f} GB)")
    # Elde edilen yüzdesel disk tasarrufunu ve kaç kat (x) sıkıştırma sağlandığını ekrana yazar.
    print(f"Disk Alanı Tasarrufu : %{compression_ratio:.2f} ({(csv_size_bytes / max(1, parquet_size_bytes)):.1f}x sıkıştırma!)")
    # Rapor bloğunu kapatan alt çizgiyi basar.
    print(f"{'='*75}\n")

    # Bu fonksiyon başka bir Python betiğinden çağrıldığında ölçüm sonuçlarını programatik kullanabilmek için sözlük (dict) döndürür.
    return {
        # Dönüştürülen kaynak CSV dosya yolunu sonuç sözlüğüne ekler.
        "csv_path": csv_path,
        # Üretilen hedef Parquet dosya yolunu sonuç sözlüğüne ekler.
        "parquet_path": parquet_path,
        # Toplam işlenen satır sayısını sonuç sözlüğüne ekler.
        "total_rows": total_rows,
        # İşlem süresini iki ondalığa yuvarlayarak sonuç sözlüğüne ekler.
        "elapsed_seconds": round(elapsed, 2),
        # Orijinal CSV boyutunu (MB) iki ondalığa yuvarlayarak sonuç sözlüğüne ekler.
        "csv_size_mb": round(csv_size_mb, 2),
        # Hedef Parquet boyutunu (MB) iki ondalığa yuvarlayarak sonuç sözlüğüne ekler.
        "parquet_size_mb": round(parquet_size_mb, 2),
        # Hesaplanan disk tasarruf yüzdesini iki ondalığa yuvarlayarak sonuç sözlüğüne ekler.
        "compression_ratio_pct": round(compression_ratio, 2)
    }


# Terminalden çalıştırıldığında parametreleri yönetip dönüşümü başlatacak ana fonksiyonu tanımlar.
def main():
    # Komut satırı argümanlarını ve --help açıklamasını yönetecek ArgumentParser nesnesini oluşturur.
    parser = argparse.ArgumentParser(description="Büyük Veri CSV -> Parquet Dönüştürücü")
    # Dönüştürülecek tekil CSV yolunu almak için --csv parametresini tanımlar (varsayılan: 1 GB+ PR veri seti).
    parser.add_argument("--csv", type=str, default="data/pull_requests_dataset.csv", help="Dönüştürülecek CSV dosyası")
    # Çıktı Parquet yolunu isteğe bağlı belirleyebilmek için --output parametresini tanımlar.
    parser.add_argument("--output", type=str, default=None, help="Hedef Parquet dosya yolu")
    # Makinenin RAM kapasitesine göre parça satır sayısını ayarlayabilmek için --chunksize parametresini tanımlar.
    parser.add_argument("--chunksize", type=int, default=100000, help="Chunk boyutu")
    # Tek komutla tüm ana CSV dosyalarını toplu dönüştürebilmek için boolean --all bayrağını tanımlar.
    parser.add_argument("--all", action="store_true", help="data/ altındaki hem tasks hem prs CSV'lerini dönüştür")
    # Terminalden girilen tüm parametreleri okuyup args nesnesinde toplar.
    args = parser.parse_args()

    # Kullanıcı --all bayrağını verdiyse toplu dönüşüm modunu çalıştırır.
    if args.all:
        # Projedeki iki ana büyük veri CSV dosyasını sırayla döngüye alır.
        for f in ["tasks_dataset.csv", "pull_requests_dataset.csv"]:
            # İşletim sisteminden bağımsız (Windows/Linux uyumlu) şekilde "data/<dosya>" yolunu birleştirir.
            path = os.path.join("data", f)
            # Dosya gerçekten diskte mevcutsa dönüşümü başlatmak için kontrol eder.
            if os.path.exists(path):
                # İlgili CSV dosyasını seçilen chunk boyutuyla Parquet'e dönüştürür.
                convert_csv_to_parquet(path, chunksize=args.chunksize)
    # --all bayrağı verilmediyse tekil dosya dönüşüm moduna geçer.
    else:
        # Yalnızca --csv (ve varsa --output) ile belirtilen tek CSV dosyasını Parquet'e dönüştürür.
        convert_csv_to_parquet(args.csv, args.output, chunksize=args.chunksize)


# Dosya başka bir modül tarafından import edildiğinde değil, yalnızca doğrudan terminalden çalıştırıldığında main() çağrılsın diye kontrol eder.
if __name__ == "__main__":
    # Komut satırı akışını ve dönüşüm işlemini başlatır.
    main()
