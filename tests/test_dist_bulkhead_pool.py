import pytest

from dist_bulkhead_pool import BulkheadFull, BulkheadPool
from dist_bulkhead_pool.cli import main


def test_isolation_and_rejection():
    pool = BulkheadPool(max_concurrent=2, max_queue=1)
    pool.try_acquire("payments")
    pool.try_acquire("payments")
    with pytest.raises(BulkheadFull):
        pool.try_acquire("payments")
    # a different downstream has its own bulkhead
    pool.try_acquire("search")
    assert pool.stats()["payments"]["inflight"] == 2
    assert pool.stats()["search"]["inflight"] == 1
    assert pool.release("payments")
    pool.try_acquire("payments")


def test_context_manager_and_stats():
    pool = BulkheadPool(max_concurrent=1)
    with pool.slot("db"):
        assert pool.stats()["db"]["inflight"] == 1
    assert pool.stats()["db"]["inflight"] == 0
    assert pool.stats()["db"]["released"] == 1


def test_cli(capsys):
    assert main(["--attempts", "4", "--max-concurrent", "2", "--json"]) == 0
    assert '"rejected"' in capsys.readouterr().out
