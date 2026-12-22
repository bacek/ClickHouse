import os
import re
import sys
import time

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance("node", stay_alive=True, main_configs=[], user_configs=["configs/users.xml"])

USER_SCRIPTS = "/var/lib/clickhouse/user_scripts"
CONFIG = """<clickhouse>
    <user_defined_executable_functions_config>/etc/clickhouse-server/functions/*.xml</user_defined_executable_functions_config>
</clickhouse>"""


def copy_to_container(local_path, container_path):
    os.system(f"docker cp {local_path} {node.docker_id}:{container_path}")


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        if node.is_built_with_memory_sanitizer():
            pytest.skip("Memory Sanitizer cannot work with vfork")
        node.replace_config("/etc/clickhouse-server/config.d/executable_user_defined_functions_config.xml", CONFIG)
        copy_to_container(os.path.join(SCRIPT_DIR, "functions/."), "/etc/clickhouse-server/functions")
        copy_to_container(os.path.join(SCRIPT_DIR, "user_scripts/."), USER_SCRIPTS)
        node.exec_in_container(["chmod", "+x", f"{USER_SCRIPTS}/module_worker.py"])
        node.restart_clickhouse()
        yield cluster
    finally:
        cluster.shutdown()


def worker_pids(transport):
    # The bracket keeps the pattern from matching the shell that runs pgrep.
    out = node.exec_in_container(["bash", "-c", f"pgrep -f 'module_worker[.]py {transport}' || true"])
    return sorted(out.split())


@pytest.mark.parametrize("prefix", ["pipe", "shm"])
def test_functions_of_a_module(started_cluster, prefix):
    add_one = "pipe_add_one" if prefix == "pipe" else "add_one"
    assert node.query(
        f"SELECT sum({prefix}_echo(number)), sum({add_one}(number)), {add_one}(toUInt64(41)) FROM numbers(100000) SETTINGS max_threads = 4"
    ) == "4999950000\t5000050000\t42\n"


@pytest.mark.parametrize("transport", ["pipe", "shm"])
def test_functions_share_one_process_pool(started_cluster, transport):
    echo, add_one = (f"{transport}_echo", "pipe_add_one" if transport == "pipe" else "add_one")
    # pool_size is 1: separate pools would leave a process per function.
    node.query(f"SELECT sum({echo}(number) + {add_one}(number)) FROM numbers(10000) SETTINGS max_threads = 4")
    assert len(worker_pids(transport)) == 1


def loading_error(function_name):
    return node.query(
        f"SELECT load_status, loading_error_message FROM system.user_defined_functions WHERE name = '{function_name}' FORMAT TSVRaw"
    )


def test_rejected_symbol_fails_only_its_function(started_cluster):
    status = loading_error("pipe_missing")
    assert status.startswith("Failed") and "cannot run the symbol 'missing'" in status
    assert node.query("SELECT pipe_echo(toUInt64(7))") == "7\n"


def test_configuration_errors(started_cluster):
    assert "'command' must be set on the module" in loading_error("bad_with_command")
    assert "which is not defined in its configuration file" in loading_error("bad_unknown_module")


def test_system_table_shows_the_module_process(started_cluster):
    assert node.query(
        "SELECT command, format, pool_size FROM system.user_defined_functions WHERE name = 'add_one' FORMAT TSV"
    ) == "module_worker.py shm\tColumnBinary\t1\n"


FUNCTIONS = {
    "pipe": {"echo": "pipe_echo", "add_one": "pipe_add_one", "add": "pipe_add"},
    "shm": {"echo": "shm_echo", "add_one": "add_one", "add": "shm_add"},
}


def fused_functions(query):
    """The fused calls in the query's tree: they are named after their chain, as outer(inner)."""
    return re.findall(r"function_name: ([^,\s]+\([^,]*\)),", node.query(f"EXPLAIN QUERY TREE {query}"))


def udf_invocations(query, query_id, settings=""):
    result = node.query(f"{query} SETTINGS max_threads = 1 {settings}", query_id=query_id)
    node.query("SYSTEM FLUSH LOGS query_log")
    invocations = node.query(
        f"SELECT ProfileEvents['ExecutableUserDefinedFunctionInvocations'] FROM system.query_log "
        f"WHERE query_id = '{query_id}' AND type = 'QueryFinish'"
    )
    return result, int(invocations)


@pytest.mark.parametrize("transport", ["pipe", "shm"])
def test_nested_calls_run_as_one_call(started_cluster, transport):
    f = FUNCTIONS[transport]
    query = f"SELECT sum({f['add']}({f['add_one']}({f['echo']}(number)), 10)) FROM numbers(100000)"

    assert fused_functions(query) == [f"{f['add']}({f['add_one']}({f['echo']}))"]

    fused, fused_calls = udf_invocations(query, f"fused_{transport}_{time.time_ns()}")
    unfused, unfused_calls = udf_invocations(
        query, f"unfused_{transport}_{time.time_ns()}", ", executable_udf_fuse_module_calls = 0"
    )
    assert fused == unfused == "5001050000\n"
    assert fused_calls > 0 and unfused_calls == 3 * fused_calls


@pytest.mark.parametrize("transport", ["pipe", "shm"])
def test_chain_the_process_refuses_is_not_fused(started_cluster, transport):
    f = FUNCTIONS[transport]
    # The worker refuses chains that end in echo.
    query = f"SELECT sum({f['echo']}({f['add_one']}(number))) FROM numbers(1000)"
    assert fused_functions(query) == []
    assert node.query(query) == "500500\n"


def test_nestings_that_cannot_be_fused(started_cluster):
    for query in [
        # A second argument that is not a constant.
        "SELECT pipe_add(pipe_echo(number), number) FROM numbers(3)",
        # Functions of two modules.
        "SELECT pipe_add_one(shm_echo(number)) FROM numbers(3)",
        # Fusion turned off.
        "SELECT pipe_add_one(pipe_echo(number)) FROM numbers(3) SETTINGS executable_udf_fuse_module_calls = 0",
    ]:
        assert fused_functions(query) == [], query
    assert node.query("SELECT pipe_add(pipe_echo(number), number), pipe_add_one(shm_echo(number)) FROM numbers(3) FORMAT TSV") == "0\t1\n2\t2\n4\t3\n"


def reload_functions():
    # The configuration has functions that fail to load on purpose, which the reload reports.
    node.query("SYSTEM RELOAD FUNCTIONS", ignore_error=True)


def test_reload_replaces_processes_only_for_a_new_executable(started_cluster):
    node.query("SELECT pipe_echo(toUInt64(1))")
    before = worker_pids("pipe")
    assert len(before) == 1

    reload_functions()
    node.query("SELECT pipe_echo(toUInt64(1))")
    assert worker_pids("pipe") == before

    node.exec_in_container(["touch", f"{USER_SCRIPTS}/module_worker.py"])
    reload_functions()
    assert node.query("SELECT pipe_echo(toUInt64(1))") == "1\n"
    # The previous pool goes away with the last function that held it.
    for _ in range(50):
        after = worker_pids("pipe")
        if before[0] not in after:
            break
        time.sleep(0.2)
    assert len(after) == 1 and after != before
