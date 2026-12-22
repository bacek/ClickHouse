#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# no-fasttest, no-msan: WebAssembly is not available.

# The spatial index reads bounding boxes from strings in the WKB format, for a WebAssembly function that declares
# `is_spatial_predicate = 1`. The function of the test returns 1 for every pair, so the result shows which pairs it is
# called for.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_LOCAL --config-file "$CUR_DIR/../../config/config.d/wasm_udf.xml" --queries-file /dev/stdin <<EOF
SET enable_analyzer = 1, query_plan_join_swap_table = 'false', use_spatial_index_in_join = 1;

INSERT INTO system.webassembly_modules (name, code)
SELECT 'spatial_join_index_wkb', raw_blob FROM file('$CUR_DIR/wasm/spatial_predicate.wasm', RawBLOB);

CREATE FUNCTION wkb_intersects LANGUAGE WASM ABI BUFFERED_V1 FROM 'spatial_join_index_wkb' :: 'always_true'
    ARGUMENTS (a String, b String) RETURNS UInt8 DETERMINISTIC SETTINGS serialization_format = 'CSV', is_spatial_predicate = 1;
CREATE FUNCTION wkb_dwithin LANGUAGE WASM ABI BUFFERED_V1 FROM 'spatial_join_index_wkb' :: 'always_true'
    ARGUMENTS (a String, b String, d Float64) RETURNS UInt8 DETERMINISTIC
    SETTINGS serialization_format = 'CSV', is_spatial_predicate = 1, spatial_expand_arg = 2;

-- The squares [0, 2] and [10, 12].
CREATE TABLE squares (id UInt8, g String) ENGINE = Memory;
INSERT INTO squares SELECT number, wkb([[(x, x), (x + 2, x), (x + 2, x + 2), (x, x + 2), (x, x)]]::Polygon) FROM (SELECT number, number * 10. AS x FROM numbers(2));

CREATE TABLE geometries (name String, g String) ENGINE = Memory;
INSERT INTO geometries VALUES
    ('point (1, 1)', unhex('0101000000000000000000F03F000000000000F03F')),
    ('point (1, 1) big endian', unhex('00000000013FF00000000000003FF0000000000000')),
    ('point (1, 1) SRID', unhex('0101000020E6100000000000000000F03F000000000000F03F')),
    ('point (1, 1) Z = 11', unhex('0101000080000000000000F03F000000000000F03F0000000000002640')),
    ('point (1, 1) ISO Z = 11', unhex('01E9030000000000000000F03F000000000000F03F0000000000002640')),
    ('point (1, 1) ISO M = 11', unhex('01D1070000000000000000F03F000000000000F03F0000000000002640')),
    ('point (1, 1) ISO ZM = 11', unhex('01B90B0000000000000000F03F000000000000F03F00000000000026400000000000002640')),
    ('point (5, 5)', wkb((5., 5.)::Point)),
    ('line (1, 1) - (11, 11)', wkb([(1., 1.), (11., 11.)]::LineString)),
    ('multipolygon at 11', wkb([[[(11., 11.), (11.5, 11.), (11.5, 11.5), (11., 11.)]]]::MultiPolygon)),
    ('collection of point (1, 1)', unhex('0107000000010000000101000000000000000000F03F000000000000F03F')),
    ('no box: empty line', unhex('010200000000000000')),
    ('no box: point (nan, nan)', unhex('0101000000000000000000F87F000000000000F87F')),
    ('no box: truncated', unhex('0101000000000000000000F03F')),
    ('no box: huge number of points', unhex('0102000000FFFFFFFF000000000000F03F000000000000F03F')),
    ('no box: unknown type', unhex('0163000000')),
    ('no box: not WKB', 'POINT (1 1)'),
    ('no box: empty string', '');

SELECT 'bounding boxes of different encodings, and strings without a bounding box, which are never skipped';
SELECT name, arraySort(groupArray(s.id)) FROM geometries JOIN squares AS s ON wkb_intersects(geometries.g, s.g) GROUP BY name ORDER BY name;
SELECT 'the same with the sides swapped';
SELECT name, arraySort(groupArray(s.id)) FROM squares AS s JOIN geometries ON wkb_intersects(s.g, geometries.g) GROUP BY name ORDER BY name;

SELECT 'computed and LowCardinality keys';
SELECT s.id FROM numbers(3) AS n JOIN squares AS s ON wkb_intersects(wkb((n.number * 5.5, n.number * 5.5)::Point), s.g) ORDER BY ALL;
SELECT s.id FROM (SELECT toLowCardinality(g) AS g FROM geometries WHERE name = 'point (1, 1)') AS n JOIN squares AS s ON wkb_intersects(n.g, s.g);

SELECT 'NULL never matches';
SELECT n.x, s.id FROM (SELECT number AS x, if(number = 0, NULL, wkb((1., 1.)::Point)) AS g FROM numbers(2)) AS n LEFT JOIN squares AS s ON wkb_intersects(n.g, s.g) ORDER BY ALL SETTINGS join_use_nulls = 1;

SELECT 'boxes at a distance: (5, 5) is 3 away from the first square and 5 away from the second one';
SELECT arraySort(groupArray(s.id)) FROM geometries JOIN squares AS s ON wkb_dwithin(geometries.g, s.g, 2.9) WHERE name = 'point (5, 5)';
SELECT arraySort(groupArray(s.id)) FROM geometries JOIN squares AS s ON wkb_dwithin(geometries.g, s.g, 3) WHERE name = 'point (5, 5)';
SELECT arraySort(groupArray(s.id)) FROM squares AS s JOIN geometries ON wkb_dwithin(s.g, geometries.g, 5) WHERE name = 'point (5, 5)';

SELECT 'the index is used for a constant distance only';
SELECT count() FROM (EXPLAIN actions = 1 SELECT 1 FROM geometries JOIN squares AS s ON wkb_dwithin(geometries.g, s.g, 3)) WHERE explain LIKE '%Spatial index%';
SELECT count() FROM (EXPLAIN actions = 1 SELECT 1 FROM geometries JOIN squares AS s ON wkb_dwithin(geometries.g, s.g, materialize(3.))) WHERE explain LIKE '%Spatial index%';
SELECT 'a distance that is not a constant';
SELECT count() FROM geometries JOIN squares AS s ON wkb_dwithin(geometries.g, s.g, materialize(0.)) WHERE name = 'point (5, 5)';

SELECT 'large and small geometries on the left, candidates in many blocks on the right';
CREATE TABLE points (id UInt64, g String) ENGINE = Memory;
INSERT INTO points SELECT number, wkb((number % 50 / 5., intDiv(number, 50) / 5.)::Point) FROM numbers(2500) SETTINGS max_block_size = 100, min_insert_block_size_rows = 100, max_insert_threads = 1;
CREATE VIEW large AS SELECT number AS id, wkb([arrayMap(i -> (number * 3. + radius * cos(i), number * 3. + radius * sin(i)), range(num_points))]::Polygon) AS g
    FROM (SELECT number, [0.3, 0.3, 0.1, 0.1][number + 1] AS radius, [7, 20, 40, 7][number + 1] AS num_points FROM numbers(4));
SELECT count(), sum(large.id * points.id) FROM large JOIN points ON wkb_intersects(large.g, points.g) SETTINGS min_joined_block_size_rows = 0, min_joined_block_size_bytes = 0;
SELECT count(), sum(large.id * points.id) FROM large JOIN points ON wkb_intersects(large.g, points.g) SETTINGS cross_join_min_rows_to_compress = 1, cross_join_min_bytes_to_compress = 1;
EOF
