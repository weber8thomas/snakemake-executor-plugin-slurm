import pytest

from snakemake_executor_plugin_slurm import ExecutorSettings
from snakemake_executor_plugin_slurm.utils import array_index_spec


def test_no_throttle_by_default():
    assert ExecutorSettings().array_throttle is None
    assert array_index_spec(1, 40) == "1-40"
    assert array_index_spec(1, 40, 0) == "1-40"


def test_throttle_appends_percent_limit():
    assert array_index_spec(1, 40, 8) == "1-40%8"
    assert array_index_spec(41, 50, "5") == "41-50%5"


def test_negative_throttle_is_rejected():
    with pytest.raises(ValueError):
        array_index_spec(1, 10, -1)
