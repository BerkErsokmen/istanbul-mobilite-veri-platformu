"""Ödev | Toplu ulaşım gece zinciri.

Aylık hat raporu bugüne kadar ayın verisi tek dosyada gelince elle kuruldu. Açık veri portalı artık önceki günün
yolculuklarını her gece yayımlıyor: her ulaşım türü (rayli, karayolu, deniz) için ayrı bir dosya ve gecenin
dosyalarını sayan bir liste. Ekip bu dosyaların her gece 03.30'da zincire alınmasını ve 6-12 Şubat haftasının
yeniden kurulmasını istiyor.

Adımlar ve kalıplar ödev belgesinde ve oturumlar/09/OKU-BENI.md dosyasının "Ödev" bölümünde. Dosyayı kaydettikten
sonra arayüzden 6-12 Şubat için geriye dönük çalıştırma başlatılır; kontrol komut terminalinde:
make odev-kontrol N=09
"""
import json
import os
from pathlib import Path

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Asset, task

KOK = os.environ["LAB_KOK"]
PORTAL = Path(KOK, "oturumlar/09/toplu")  # portalın kayıtlı dosyaları ve gece listeleri
TOPLU = Asset("lake.silver.toplu_gece")   # silver görevinin güncellediği tablo

# Adım 1: GECE, çalıştırmanın mantıksal tarihi.
GECE = "{{ ds }}"

with DAG(
    dag_id="odev_toplu_gece",
    # Adım 1: zamanlama, ilk ve son gece, kaçırılan geceler, aynı anda çalışan gece sayısı ve ortak ayarlar.
    schedule="30 3 * * *",
start_date=pendulum.datetime(2024, 2, 6, tz="Europe/Istanbul"),
    end_date=pendulum.datetime(2024, 2, 12, 23, 59, tz="Europe/Istanbul"),
    catchup=False,
    max_active_runs=1,
    default_args={
        "cwd": KOK,
        "retries": 2,
        "retry_delay": pendulum.duration(seconds=15),
    },
):

    @task
    def dosyalar(ds=None):
        """Gecenin listesindeki ulaşım türlerini döndürür: ["rayli", "karayolu", "deniz"]."""
        liste = json.loads((PORTAL / f"{ds}_liste.json").read_text(encoding="utf-8"))
        return [d["tur"] for d in liste["dosyalar"]]

    @task.bash
    def dosya_indir(tur):
        """Bir ulaşım türünün dosyasını indirir."""
        return f"bash gece/toplu_indir.sh {GECE} {tur}"

    # Adım 2: bronze, kalite ve silver görevleri. Komutları:
    #   bronze  bash gece/duckdb.sh gece/toplu_bronze.sql <gece>
    #   kalite  bash gece/duckdb.sh gece/toplu_kalite.sql <gece>
    #   silver  dbt-core run --project-dir gece/dbt --select toplu_gece
    bronze = BashOperator(task_id="bronze", bash_command=f"bash gece/duckdb.sh gece/toplu_bronze.sql {GECE}")
    kalite = BashOperator(task_id="kalite", bash_command=f"bash gece/duckdb.sh gece/toplu_kalite.sql {GECE}",
                          retries=0)
    silver = BashOperator(task_id="silver", bash_command="dbt-core run --project-dir gece/dbt --select toplu_gece",
                          outlets=[TOPLU])
    # Adım 3: her ulaşım türü için bir indirme görevi ve görevlerin sırası.
    indir = dosya_indir.expand(tur=dosyalar())
    indir >> bronze >> kalite >> silver

# Not: soruların cevapları Cevap: satırının altına, her satır # ile başlayarak yazılır.
# 1. 10 Şubat gecesinde dosya_indir görevinin karayolu örneği kaç kez çalıştı? İlk deneme neden başarısız oldu ve
#    Airflow ne yaptı? Görevde yeniden deneme olmasaydı bronze, kalite ve silver hangi durumda kalırdı?
#    Cevap: 2 kez çalıştı. İlk denemedeki başarısızlık hata kodu:
#   "HATA: portal 2024-02-10_karayolu.csv.gz için 504 Gateway Timeout döndü (1. deneme)." (return code 1, AirflowException).
#    Airflow görevi Yeniden Denenecek (up_for_retry) durumuna alıp 15 saniye (retry_delay) bekledi ve 21:50:14'te ikinci
#    denemeyi başlattı; ikinci denemede dosya indi (2024-02-10_karayolu.csv.gz, 12891 satır, return code 0).
#    Görevde yeniden deneme olmasaydı karayolu örneği Başarısız (failed), bronze, kalite ve silver ise çalışmadan
#    Yukarı Akış Başarısız (upstream_failed) durumunda kalırdı.
#
# 2. Zincir her gece 03.30'da çalışıyor. schedule "30 1 * * *" olsaydı 6 Şubat gecesinin çalıştırmasında {{ ds }}
#    hangi tarihi verirdi ve dosya_indir hangi dosyayı isterdi? Neden?
#    Cevap:
#    {{ ds }} 2024-02-05 tarihini verirdi ve dosya_indir 2024-02-05_rayli.csv.gz, 2024-02-05_karayolu.csv.gz ve
#    2024-02-05_deniz.csv.gz dosyalarını isterdi (dosyalar görevi de 2024-02-05_liste.json dosyasını okurdu).
#    Çünkü İstanbul UTC+3 saat dilimindedir; 6 Şubat 01.30 (İstanbul) anı UTC'de bir önceki gün 22.30'a denk gelir
#    ve {{ ds }} UTC tarihini üretir. Portalda yalnızca 6-12 Şubat kayıtlı olduğundan bu gece bulunamazdı.
#
# 3. Aylık hat raporu lake.silver.toplu_gece tablosundan kurulacak ve tablo her güncellendiğinde yeniden kurulmalı.
#    Raporu kuran DAG'ın schedule satırını yazın. Raporu neden bir saate bağlamadığınızı bir cümleyle açıklayın.
#    Cevap:
#    schedule=[TOPLU],  # TOPLU = Asset("lake.silver.toplu_gece")
#    Gece zinciri geç biter, hata verip durur ya da geçmiş bir gece yeniden çalıştırılırsa saate bağlı bir DAG eski
#    veriyle çalışır; varlığa bağlı zamanlama ise raporun yalnızca tablo güncellendiğinde yeniden kurulmasını sağlar.
#
