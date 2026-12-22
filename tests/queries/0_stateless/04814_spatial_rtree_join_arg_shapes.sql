-- Which shapes of the arguments of a spatial predicate can use the spatial index of a join, and the results for each.

-- The plan shows the names of the subcolumns.
SET optimize_functions_to_subcolumns = 1;

DROP TABLE IF EXISTS rtree_join_pts;
DROP TABLE IF EXISTS rtree_join_polys;

-- Same geometries in both representations: native geo types and WKB bytes.
CREATE TABLE rtree_join_pts (id Int32, pt Point, wkb String) ENGINE = Memory;
CREATE TABLE rtree_join_polys (id Int32, poly Polygon, wkb Nullable(String)) ENGINE = Memory;

INSERT INTO rtree_join_pts VALUES
    (1, (1., 1.),     unhex('0101000000000000000000F03F000000000000F03F')),
    (2, (12., 12.),   unhex('010100000000000000000028400000000000002840')),
    (3, (100., 100.), unhex('010100000000000000000059400000000000005940'));

INSERT INTO rtree_join_polys VALUES
    (10, [[(0., 0.), (4., 0.), (4., 4.), (0., 4.)]],
         unhex('010300000001000000050000000000000000000000000000000000000000000000000010400000000000000000000000000000104000000000000010400000000000000000000000000000104000000000000000000000000000000000')),
    (20, [[(10., 10.), (14., 10.), (14., 14.), (10., 14.)]],
         unhex('01030000000100000005000000000000000000244000000000000024400000000000002C4000000000000024400000000000002C400000000000002C4000000000000024400000000000002C4000000000000024400000000000002440')),
    -- contains none of the points, so LEFT JOIN has an unmatched left row
    (30, [[(50., 50.), (54., 50.), (54., 54.), (50., 54.)]],
         unhex('01030000000100000005000000000000000000494000000000000049400000000000004B4000000000000049400000000000004B400000000000004B4000000000000049400000000000004B4000000000000049400000000000004940'));

SELECT '-- WKB args behind readWKB*/assumeNotNull --';
SELECT trim(explain) FROM (
    EXPLAIN actions = 1 SELECT p.id FROM rtree_join_polys p JOIN rtree_join_pts t
    ON pointInPolygon(readWKBPoint(t.wkb), readWKBPolygon(assumeNotNull(p.wkb)))
) WHERE explain LIKE '%Spatial index%';

SELECT '-- and it returns the right pairs --';
SELECT t.id, p.id FROM rtree_join_polys p JOIN rtree_join_pts t
ON pointInPolygon(readWKBPoint(t.wkb), readWKBPolygon(assumeNotNull(p.wkb)))
ORDER BY t.id, p.id;

SELECT '-- identical to the same predicate as a post-join filter --';
SELECT t.id, p.id FROM rtree_join_polys p CROSS JOIN rtree_join_pts t
WHERE pointInPolygon(readWKBPoint(t.wkb), readWKBPolygon(assumeNotNull(p.wkb)))
ORDER BY t.id, p.id;

SELECT '-- native geo columns --';
SELECT trim(explain) FROM (
    EXPLAIN actions = 1 SELECT p.id FROM rtree_join_polys p JOIN rtree_join_pts t
    ON pointInPolygon(t.pt, p.poly)
) WHERE explain LIKE '%Spatial index%';

SELECT '-- and it returns the right pairs --';
SELECT t.id, p.id FROM rtree_join_polys p JOIN rtree_join_pts t
ON pointInPolygon(t.pt, p.poly)
ORDER BY t.id, p.id;

SELECT '-- computed argument --';
SELECT trim(explain) FROM (
    EXPLAIN actions = 1 SELECT p.id FROM rtree_join_polys p JOIN rtree_join_pts t
    ON pointInPolygon((t.pt.1 + 20., t.pt.2 + 20.), p.poly)
) WHERE explain LIKE '%Spatial index%';

SELECT '-- shifting by -88 moves point 3 (100 100) into the second polygon --';
SELECT t.id, p.id FROM rtree_join_polys p JOIN rtree_join_pts t
ON pointInPolygon((t.pt.1 - 88., t.pt.2 - 88.), p.poly)
ORDER BY t.id, p.id;

SELECT '-- LEFT JOIN over WKB args keeps unmatched left rows --';
SELECT p.id, t.id FROM rtree_join_polys p LEFT JOIN rtree_join_pts t
ON pointInPolygon(readWKBPoint(t.wkb), readWKBPolygon(assumeNotNull(p.wkb)))
ORDER BY p.id, t.id;

DROP TABLE rtree_join_pts;
DROP TABLE rtree_join_polys;
