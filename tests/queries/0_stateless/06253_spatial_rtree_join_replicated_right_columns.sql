-- The right side of a spatial join can be the output of another join, whose columns arrive as
-- ColumnReplicated when rows repeat. They used to be read as plain `String` columns.

DROP TABLE IF EXISTS rtree_repl_pts;
DROP TABLE IF EXISTS rtree_repl_polys;

-- Same geometries in both representations: native geo types and WKB bytes.
CREATE TABLE rtree_repl_pts (id Int32, pt Point, wkb String) ENGINE = Memory;
CREATE TABLE rtree_repl_polys (id Int32, poly Polygon, wkb Nullable(String)) ENGINE = Memory;

INSERT INTO rtree_repl_pts VALUES
    (1, (1., 1.),     unhex('0101000000000000000000F03F000000000000F03F')),
    (2, (12., 12.),   unhex('010100000000000000000028400000000000002840')),
    (3, (100., 100.), unhex('010100000000000000000059400000000000005940'));

INSERT INTO rtree_repl_polys VALUES
    (10, [[(0., 0.), (4., 0.), (4., 4.), (0., 4.)]],
         unhex('010300000001000000050000000000000000000000000000000000000000000000000010400000000000000000000000000000104000000000000010400000000000000000000000000000104000000000000000000000000000000000')),
    (20, [[(10., 10.), (14., 10.), (14., 14.), (10., 14.)]],
         unhex('01030000000100000005000000000000000000244000000000000024400000000000002C4000000000000024400000000000002C400000000000002C4000000000000024400000000000002C4000000000000024400000000000002440')),
    -- contains none of the points, so LEFT JOIN has an unmatched left row
    (30, [[(50., 50.), (54., 50.), (54., 54.), (50., 54.)]],
         unhex('01030000000100000005000000000000000000494000000000000049400000000000004B4000000000000049400000000000004B400000000000004B4000000000000049400000000000004B4000000000000049400000000000004940'));


DROP TABLE IF EXISTS rtree_repl_copies;
CREATE TABLE rtree_repl_copies (id Int32, copy UInt8) ENGINE = Memory;
INSERT INTO rtree_repl_copies SELECT id, number FROM rtree_repl_pts, numbers(3);

SET enable_lazy_columns_replication = 1, query_plan_join_swap_table = 0;

SELECT count() FROM (
    EXPLAIN actions = 1 SELECT p.id, t.id, t.copy FROM rtree_repl_polys p
    JOIN (SELECT pts.id AS id, pts.wkb AS wkb, c.copy AS copy FROM rtree_repl_pts pts JOIN rtree_repl_copies c ON pts.id = c.id) t
    ON pointInPolygon(readWKBPoint(t.wkb), readWKBPolygon(assumeNotNull(p.wkb)))
) WHERE explain LIKE '%Spatial index%';

SELECT p.id, t.id, t.copy FROM rtree_repl_polys p
JOIN (SELECT pts.id AS id, pts.wkb AS wkb, c.copy AS copy FROM rtree_repl_pts pts JOIN rtree_repl_copies c ON pts.id = c.id) t
ON pointInPolygon(readWKBPoint(t.wkb), readWKBPolygon(assumeNotNull(p.wkb)))
ORDER BY t.id, t.copy;


DROP TABLE rtree_repl_pts;
DROP TABLE rtree_repl_polys;
DROP TABLE rtree_repl_copies;
