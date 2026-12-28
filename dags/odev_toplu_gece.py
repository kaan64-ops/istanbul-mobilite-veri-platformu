"""Ödev | Toplu ulaşım gece zinciri."""

import json
import os
from pathlib import Path

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Asset, task

KOK = os.environ["LAB_KOK"]
PORTAL = Path(KOK, "oturumlar/09/toplu")
TOPLU = Asset("lake.silver.toplu_gece")

# Adım 1: Gece ve zamanlama
GECE = "{{ ds }}"

with DAG(
    dag_id="odev_toplu_gece",
    schedule="30 3 * * *",
    start_date=pendulum.datetime(
        2024, 2, 6, tz="Europe/Istanbul"
    ),
    end_date=pendulum.datetime(
        2024, 2, 12, 23, 59, tz="Europe/Istanbul"
    ),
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

    # Adım 2: Bronze, kalite ve silver
    bronze = BashOperator(
        task_id="bronze",
        bash_command=f"bash gece/duckdb.sh gece/toplu_bronze.sql {GECE}",
    )

    kalite = BashOperator(
        task_id="kalite",
        bash_command=f"bash gece/duckdb.sh gece/toplu_kalite.sql {GECE}",
        retries=0,
    )

    silver = BashOperator(
        task_id="silver",
        bash_command="dbt-core run --project-dir gece/dbt --select toplu_gece",
        outlets=[TOPLU],
    )

    # Adım 3: Dynamic task mapping ve görev sırası
    indir = dosya_indir.expand(tur=dosyalar())

    indir >> bronze >> kalite >> silver


# Not: soruların cevapları Cevap: satırının altına,
# her satır # ile başlayarak yazılır.

# 1. 10 Şubat gecesinde dosya_indir görevinin karayolu örneği kaç kez çalıştı? İlk deneme neden başarısız oldu ve
#    Airflow ne yaptı? Görevde yeniden deneme olmasaydı bronze, kalite ve silver hangi durumda kalırdı?
#    Cevap:
# Beklenen sonuç: Karayolu görevi 2 kez çalışır.
# İlk deneme 504 Gateway Timeout nedeniyle başarısız olur.
# Airflow görevi up_for_retry durumuna alır ve 15 saniye
# sonra yalnızca karayolu görevini yeniden çalıştırır.
# İkinci deneme başarılı olur. Retry olmasaydı bronze,
# kalite ve silver upstream_failed durumunda kalırdı.

# 2. Zincir her gece 03.30'da çalışıyor. schedule "30 1 * * *" olsaydı 6 Şubat gecesinin çalıştırmasında {{ ds }}
#    hangi tarihi verirdi ve dosya_indir hangi dosyayı isterdi? Neden?
#    Cevap:
# İstanbul saatiyle 2024-02-06 01:30, UTC saatine göre
# 2024-02-05 22:30 olur. Bu nedenle {{ ds }} UTC mantıksal
# tarihinden 2024-02-05 değerini üretir.
# dosya_indir 2024-02-05 tarihli dosyayı isterdi.
# 03:30 İstanbul saati ise UTC'de aynı gün 00:30 olur.

# 3. Aylık hat raporu lake.silver.toplu_gece tablosundan kurulacak ve tablo her güncellendiğinde yeniden kurulmalı.
#    Raporu kuran DAG'ın schedule satırını yazın. Raporu neden bir saate bağlamadığınızı bir cümleyle açıklayın.
#    Cevap:
# schedule=[Asset("lake.silver.toplu_gece")]
# Rapor sabit bir saate değil, silver tablosunun başarılı
# güncellenmesine bağlanır; böylece güncel veri hazır
# olduğunda otomatik olarak yeniden oluşturulur.
