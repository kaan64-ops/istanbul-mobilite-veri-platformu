.pager off

-- Oturum 4 odevi
-- Trafik silver tablosu: backfill, MERGE ve tekillestirme

-- Adim 1: API yanitlarinin tipli gorunumu

CREATE OR REPLACE VIEW trafik_api AS
SELECT
    r.DATE_TIME::TIMESTAMP AS DATE_TIME,
    r.GEOHASH,
    r.LATITUDE::DOUBLE AS LATITUDE,
    r.LONGITUDE::DOUBLE AS LONGITUDE,
    r.MINIMUM_SPEED::BIGINT AS MINIMUM_SPEED,
    r.MAXIMUM_SPEED::BIGINT AS MAXIMUM_SPEED,
    r.AVERAGE_SPEED::BIGINT AS AVERAGE_SPEED,
    r.NUMBER_OF_VEHICLES::BIGINT AS NUMBER_OF_VEHICLES,
    parse_filename(filename) AS _kaynak_dosya,
    strptime(
        left(parse_filename(filename), 16),
        '%Y-%m-%dT%H-%M'
    ) AS _cekim_zamani
FROM (
    SELECT unnest(result.records) AS r, filename
    FROM read_json(
        [
            'veri/api/trafik_1_subat/*.json',
            'veri/api/trafik_2_subat/*.json'
        ],
        filename = true
    )
);

-- Adim 2: Silver trafik tablosu

CREATE TABLE IF NOT EXISTS lake.silver.trafik (
    DATE_TIME TIMESTAMP,
    GEOHASH VARCHAR,
    LATITUDE DOUBLE,
    LONGITUDE DOUBLE,
    MINIMUM_SPEED BIGINT,
    MAXIMUM_SPEED BIGINT,
    AVERAGE_SPEED BIGINT,
    NUMBER_OF_VEHICLES BIGINT,
    _kaynak_dosya VARCHAR,
    _cekim_zamani TIMESTAMP
)
PARTITIONED BY (month(DATE_TIME));

-- Adim 3: Ocak backfill

MERGE INTO lake.silver.trafik AS h
USING (
    SELECT
        DATE_TIME::TIMESTAMP AS DATE_TIME,
        GEOHASH,
        LATITUDE::DOUBLE AS LATITUDE,
        LONGITUDE::DOUBLE AS LONGITUDE,
        MINIMUM_SPEED::BIGINT AS MINIMUM_SPEED,
        MAXIMUM_SPEED::BIGINT AS MAXIMUM_SPEED,
        AVERAGE_SPEED::BIGINT AS AVERAGE_SPEED,
        NUMBER_OF_VEHICLES::BIGINT AS NUMBER_OF_VEHICLES,
        _kaynak_dosya,
        _yukleme_zamani::TIMESTAMP AS _cekim_zamani
    FROM lake.bronze.trafik
    WHERE _kaynak_dosya = 'trafik_2024_01.csv.gz'
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY DATE_TIME, GEOHASH
        ORDER BY _yukleme_zamani DESC
    ) = 1
) AS k
ON h.DATE_TIME = k.DATE_TIME AND h.GEOHASH = k.GEOHASH
WHEN MATCHED AND k._cekim_zamani > h._cekim_zamani
    THEN UPDATE BY NAME
WHEN NOT MATCHED
    THEN INSERT BY NAME;

-- Adim 4: API kayitlarinin MERGE ile yuklenmesi

MERGE INTO lake.silver.trafik AS h
USING (
    SELECT *
    FROM trafik_api
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY DATE_TIME, GEOHASH
        ORDER BY _cekim_zamani DESC
    ) = 1
) AS k
ON h.DATE_TIME = k.DATE_TIME AND h.GEOHASH = k.GEOHASH
WHEN MATCHED AND k._cekim_zamani > h._cekim_zamani
    THEN UPDATE BY NAME
WHEN NOT MATCHED
    THEN INSERT BY NAME;

-- Adim 5: Kontrol sorgulari

SELECT
    CASE
        WHEN DATE_TIME < TIMESTAMP '2024-02-01'
            THEN 'Ocak'
        ELSE day(DATE_TIME) || ' Şubat'
    END AS donem,
    count(*) AS satir,
    sum(NUMBER_OF_VEHICLES) AS arac
FROM lake.silver.trafik
GROUP BY 1
ORDER BY min(DATE_TIME);

SELECT count(*) AS snapshot
FROM iceberg_snapshots('lake.silver.trafik');

-- Ileri gorev 1: Ayni cekimde tekrarlanan olcumler

SELECT
    DATE_TIME,
    GEOHASH,
    _cekim_zamani,
    count(*) AS tekrar_sayisi
FROM trafik_api
GROUP BY DATE_TIME, GEOHASH, _cekim_zamani
HAVING count(*) > 1
ORDER BY DATE_TIME, GEOHASH, _cekim_zamani;

-- Ileri gorev 2: Tekrarlarin bulundugu kaynak dosyalar

SELECT
    DATE_TIME,
    GEOHASH,
    _cekim_zamani,
    count(*) AS tekrar_sayisi,
    list(DISTINCT _kaynak_dosya ORDER BY _kaynak_dosya)
        AS kaynak_dosyalar
FROM trafik_api
GROUP BY DATE_TIME, GEOHASH, _cekim_zamani
HAVING count(*) > 1
ORDER BY DATE_TIME, GEOHASH, _cekim_zamani;

