#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-msan

# A WASM function may take a name that a built-in matches only in another letter case. It takes
# the calls one of its overloads accepts, and the built-in keeps the others and its exact spelling.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

${CLICKHOUSE_CLIENT} << 'EOF'
DROP FUNCTION IF EXISTS st_length;
DROP FUNCTION IF EXISTS st_union;
DELETE FROM system.webassembly_modules WHERE name = 'columnar_abi_shared_name';
EOF

cat "${CUR_DIR}/wasm/columnar_abi.wasm" \
  | ${CLICKHOUSE_CLIENT} --query \
    "INSERT INTO system.webassembly_modules (name, code) SELECT 'columnar_abi_shared_name', code FROM input('code String') FORMAT RawBlob"

${CLICKHOUSE_CLIENT} << 'EOF'
SELECT '-- the exact spelling of a built-in stays taken';
CREATE FUNCTION ST_Length LANGUAGE WASM ABI COLUMNAR_V1 FROM 'columnar_abi_shared_name' :: 'str_byte_sum_col'
    ARGUMENTS (s String) RETURNS UInt64 DETERMINISTIC; -- { serverError FUNCTION_ALREADY_EXISTS }
DROP FUNCTION ST_Length; -- { serverError CANNOT_DROP_FUNCTION }
DROP FUNCTION IF EXISTS st_length;
DROP FUNCTION st_length; -- { serverError UNKNOWN_FUNCTION }

SELECT '-- another letter case is free, for a scalar function and an aggregate function';
CREATE FUNCTION st_length LANGUAGE WASM ABI COLUMNAR_V1 FROM 'columnar_abi_shared_name' :: 'str_byte_sum_col'
    ARGUMENTS (s String) RETURNS UInt64 DETERMINISTIC;
CREATE FUNCTION st_union LANGUAGE WASM ABI COLUMNAR_V1 FROM 'columnar_abi_shared_name' :: 'bytes_equal_col'
    ARGUMENTS (a String, b String) RETURNS UInt8 DETERMINISTIC;

SELECT '-- the WASM function takes the calls it has an overload for';
SELECT st_length('abc'), st_length(materialize('abc')), st_union('a', 'a'), st_union('a', materialize('b'));

SELECT '-- the built-in takes the others';
SELECT st_length(readWKTLineString('LINESTRING (0 0, 3 4)')), ST_Length(readWKTLineString('LINESTRING (0 0, 3 4)'));
SELECT ST_Length('abc'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT wkt(st_union(p)) FROM (SELECT [[(0., 0.), (1., 0.), (1., 1.), (0., 0.)]]::Polygon AS p UNION ALL SELECT [[(0., 0.), (1., 1.), (0., 1.), (0., 0.)]]::Polygon);
SELECT k, st_union(toString(k), 'a') AS same, wkt(ST_Union(p)) FROM (SELECT number AS k, [[(0., 0.), (1., 0.), (1., 1.), (0., 0.)]]::Polygon AS p FROM numbers(2)) GROUP BY k ORDER BY k;

SELECT '-- drop and create again';
DROP FUNCTION st_length;
DROP FUNCTION st_union;
SELECT st_length(readWKTLineString('LINESTRING (0 0, 3 4)'));
CREATE FUNCTION st_length LANGUAGE WASM ABI COLUMNAR_V1 FROM 'columnar_abi_shared_name' :: 'str_byte_sum_col'
    ARGUMENTS (s String) RETURNS UInt64 DETERMINISTIC;
SELECT st_length('abc');
DROP FUNCTION st_length;
EOF

${CLICKHOUSE_CLIENT} --query "DELETE FROM system.webassembly_modules WHERE name = 'columnar_abi_shared_name'"
