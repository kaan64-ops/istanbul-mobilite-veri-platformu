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
GECE = "2024-02-06"

with DAG(
    dag_id="odev_toplu_gece",
    # Adım 1: zamanlama, ilk ve son gece, kaçırılan geceler, aynı anda çalışan gece sayısı ve ortak ayarlar.
    schedule=None,
    default_args={"cwd": KOK},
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

    # Adım 3: her ulaşım türü için bir indirme görevi ve görevlerin sırası.


# Not: soruların cevapları Cevap: satırının altına, her satır # ile başlayarak yazılır.
# 1. 10 Şubat gecesinde dosya_indir görevinin karayolu örneği kaç kez çalıştı? İlk deneme neden başarısız oldu ve
#    Airflow ne yaptı? Görevde yeniden deneme olmasaydı bronze, kalite ve silver hangi durumda kalırdı?
#    Cevap:
#
# 2. Zincir her gece 03.30'da çalışıyor. schedule "30 1 * * *" olsaydı 6 Şubat gecesinin çalıştırmasında {{ ds }}
#    hangi tarihi verirdi ve dosya_indir hangi dosyayı isterdi? Neden?
#    Cevap:
#
# 3. Aylık hat raporu lake.silver.toplu_gece tablosundan kurulacak ve tablo her güncellendiğinde yeniden kurulmalı.
#    Raporu kuran DAG'ın schedule satırını yazın. Raporu neden bir saate bağlamadığınızı bir cümleyle açıklayın.
#    Cevap:
#
