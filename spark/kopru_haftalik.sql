-- Oturum 6 | Ödev: bir hafta önceyle karşılaştırma
-- Bu dosyayı siz dolduruyorsunuz. Çalıştırma, terminalde depo kökünden:
--   bash oturumlar/06/spark.sh -f spark/kopru_haftalik.sql
-- Dosya kendi başına çalışır: ikinci kez çalıştığında aynı tabloyu verir.

-- Adım 1. lake.gold.kopru_haftalik tablosu
-- Kaynak: lake.gold.kopru_saatlik. Her köprü, gün ve saat için bir satır. Kolonlar:
--   kopru, tarih, saat, ort_arac  kaynak tablodaki gibi
--   gecen_hafta                   aynı köprüde, 7 gün önce, aynı saatteki ort_arac
--   fark                          ort_arac - gecen_hafta, bir ondalıkla
-- 7 gün önceki satırı olmayan satırlar tabloya girmez.



CREATE OR REPLACE TABLE lake.gold.kopru_haftalik
USING iceberg
AS
SELECT b.kopru,
       b.tarih,
       b.saat,
       b.ort_arac,
       g.ort_arac AS gecen_hafta,
       round(b.ort_arac - g.ort_arac, 1) AS fark
FROM lake.gold.kopru_saatlik b
JOIN lake.gold.kopru_saatlik g
  ON b.kopru = g.kopru
 AND b.saat = g.saat
 AND g.tarih = date_sub(b.tarih, 7);

-- Adım 2. Bakım ekibinin sorusu: gece 03.00'te trafiği haftadan haftaya en çok oynayan köprü
-- Her köprü için saat 3 satırlarında fark'ın mutlak değerinin ortalaması (abs), büyükten küçüğe.



SELECT kopru,
       round(avg(abs(fark)), 1) AS ort_oynama
FROM lake.gold.kopru_haftalik
WHERE saat = 3
GROUP BY kopru
ORDER BY ort_oynama DESC;

-- Performans notu. Her sorunun altındaki Cevap satırını doldurun; satırlar -- ile başlar.
-- 1. Spark Adım 1'deki join için hangi stratejiyi seçti? Planın hangi satırında gördünüz, neden bu stratejiyi seçti?
-- Cevap: Spark BroadcastHashJoin stratejisini secti.
-- EXPLAIN ciktisinda BroadcastHashJoin, Inner, BuildRight satirinda gorulmektedir.
-- Kaynak tablo 40083 satirdan ve toplam 208.1 KB boyutunda tek dosyadan olusmaktadir.
-- Tablo kucuk oldugu icin sag taraf bellekte hash tablosu olarak yayinlanabilir.
-- Boylece maliyetli shuffle ve siralama islemlerinden kacinilir.
-- 2. lake.gold.kopru_haftalik kaç dosyadan oluşuyor? Bu tabloya partition ekler miydiniz? Neden?
-- Cevap: Haftalik tablo 261.5 KB boyutunda tek dosyadan olusmaktadir.
-- Bu tabloya partition eklemezdim.
-- Uygulama 4 deneyinde partition olmayan saatlik tablo 1 dosya ve 208.1 KB iken,
-- gunluk partition tablosu 343 dosya ve ortalama 3.0 KB dosya boyutuna sahiptir.
-- Ayni sorgu partition olmayan tabloda 0.649 saniye,
-- partition olan tabloda 2.370 saniye surmustur.
-- Cok sayida kucuk dosya olusmasi dosya acma ve planlama maliyetini artirmaktadir.
-- Yil boyunca trafik analizi yapildigi icin tarih bazli partition avantaj saglamamistir.
-- 3. Adım 2'nin sonucuna göre bakım ekibi geçen haftanın gece trafiğine hangi köprüde en az güvenebilir?
-- Cevap: Yavuz Sultan Selim Köprüsü.
-- Gece 03.00 icin haftalik ortalama mutlak trafik degisimi 13.1 aractir.
-- Bes kopru arasinda en yuksek oynama bu koprudedir.
-- Bu nedenle bakim ekibi gecen haftanin gece trafigine en az bu koprude guvenebilir.
