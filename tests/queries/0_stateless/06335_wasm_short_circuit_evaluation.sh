#!/usr/bin/env bash
# Tags: no-fasttest, no-msan

# WebAssembly modules and functions are server-wide, so their names carry the database.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

MODULE="short_circuit_${CLICKHOUSE_DATABASE}"
FIB="fib_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --query "DROP FUNCTION IF EXISTS ${FIB}; DELETE FROM system.webassembly_modules WHERE name = '${MODULE}'"
${CLICKHOUSE_CLIENT} --query "INSERT INTO system.webassembly_modules (name, code) SELECT '${MODULE}', code FROM input('code String') FORMAT RawBlob" < "${CUR_DIR}/wasm/faulty.wasm"

${CLICKHOUSE_CLIENT} << EOF
CREATE FUNCTION ${FIB} LANGUAGE WASM ABI ROW_DIRECT FROM '${MODULE}' :: 'fib' ARGUMENTS (UInt32) RETURNS UInt32;

-- The function fails for 0, so these work only if it is not called for the rows that the other argument rejects.
SELECT ${FIB}(0 :: UInt32); -- { serverError WASM_ERROR }
SELECT groupArray(number > 0 AND ${FIB}(number :: UInt32) > 1) FROM numbers(6) SETTINGS short_circuit_function_evaluation = 'enable';
SELECT groupArray(if(number > 0, ${FIB}(number :: UInt32), 0)) FROM numbers(6) SETTINGS short_circuit_function_evaluation = 'enable';
SELECT groupArray(number > 0 AND ${FIB}(number :: UInt32) > 1) FROM numbers(6) SETTINGS short_circuit_function_evaluation = 'disable'; -- { serverError WASM_ERROR }

DROP FUNCTION ${FIB};
DELETE FROM system.webassembly_modules WHERE name = '${MODULE}';
EOF
