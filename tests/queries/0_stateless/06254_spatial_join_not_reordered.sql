-- Join reordering keeps a spatial join as one relation: an outer join must not flatten it into its
-- group of tables and move it. Each subquery below is a spatial join, and the hash join on the trip
-- key stays on top of both. Parquet files give the reordering no row counts, as in real queries
-- over Parquet, which is when it used to move the spatial join.

DROP TABLE IF EXISTS sjr_trips;
DROP TABLE IF EXISTS sjr_zones;

CREATE TABLE sjr_trips (tripkey UInt32, pickup String, dropoff String) ENGINE = File(Parquet);
CREATE TABLE sjr_zones (zonekey UInt32, boundary String) ENGINE = File(Parquet);

INSERT INTO sjr_trips SELECT number,
    wkb((toFloat64(number % 10) + 0.5, toFloat64(intDiv(number, 10) % 10) + 0.5)::Point),
    wkb((toFloat64((number + 3) % 10) + 0.5, toFloat64(intDiv(number, 10) % 10) + 0.5)::Point)
FROM numbers(1000);

-- 1x1 squares covering the 10x10 grid.
INSERT INTO sjr_zones SELECT number,
    wkb([[(x, y), (x + 1, y), (x + 1, y + 1), (x, y + 1), (x, y)]]::Polygon)
FROM (SELECT number, toFloat64(number % 10) AS x, toFloat64(intDiv(number, 10)) AS y FROM numbers(100));

SELECT trim(explain) NOT LIKE '%SpatialRTreeJoin%' AS hash_join_on_top FROM (
    EXPLAIN SELECT count()
    FROM (SELECT t.tripkey AS k, z.zonekey AS pz FROM sjr_zones z JOIN sjr_trips t
          ON pointInPolygon(readWKBPoint(t.pickup), readWKBPolygon(z.boundary))) p
    JOIN (SELECT t.tripkey AS k, z.zonekey AS dz FROM sjr_zones z JOIN sjr_trips t
          ON pointInPolygon(readWKBPoint(t.dropoff), readWKBPolygon(z.boundary))) d
    ON p.k = d.k
    WHERE pz != dz
) WHERE explain LIKE '%Join (%' LIMIT 1;

SELECT count()
FROM (SELECT t.tripkey AS k, z.zonekey AS pz FROM sjr_zones z JOIN sjr_trips t
      ON pointInPolygon(readWKBPoint(t.pickup), readWKBPolygon(z.boundary))) p
JOIN (SELECT t.tripkey AS k, z.zonekey AS dz FROM sjr_zones z JOIN sjr_trips t
      ON pointInPolygon(readWKBPoint(t.dropoff), readWKBPolygon(z.boundary))) d
ON p.k = d.k
WHERE pz != dz;

DROP TABLE sjr_trips;
DROP TABLE sjr_zones;
