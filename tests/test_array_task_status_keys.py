"""sacct status of array tasks must be keyed by <parent>_<task>."""

import asyncio
import logging

from snakemake_executor_plugin_slurm import _status_lookup_ids
from snakemake_executor_plugin_slurm.job_status_query import (
    query_job_status,
    query_job_status_sacct,
)

# sacct -X --format=JobIdRaw,JobID,State of a running 3-task array, a plain
# job and a pending array (real output shape, SLURM 25.11). The task holding the
# parent id (here _3) finished first; tasks 1 and 2 are still running.
SACCT_OUT = (
    "66235707|66235701_1|RUNNING\n"
    "66235708|66235701_2|RUNNING\n"
    "66235701|66235701_3|COMPLETED\n"
    "66235800|66235800|COMPLETED\n"
    "66235900|66235900_[1-4]|PENDING\n"
)


def _statuses(out):
    command = "printf " + repr(out).replace("'", '"')
    status, _ = asyncio.run(query_job_status(command, logging.getLogger("test")))
    return status


def _lookup(status, external_jobid):
    key = next((c for c in _status_lookup_ids(external_jobid) if c in status), None)
    return status.get(key)


def test_sacct_query_requests_job_id_column():
    assert "--format=JobIdRaw,JobID,State" in query_job_status_sacct("uuid")


def test_running_tasks_do_not_inherit_status_of_task_with_parent_id():
    status = _statuses(SACCT_OUT)
    assert _lookup(status, "66235701_1") == "RUNNING"
    assert _lookup(status, "66235701_2") == "RUNNING"
    assert _lookup(status, "66235701_3") == "COMPLETED"
    assert _lookup(status, "66235800") == "COMPLETED"


def test_pending_array_tasks_stay_unresolved():
    status = _statuses(SACCT_OUT)
    # not in sacct output as a task yet -> treated as still queued
    assert _lookup(status, "66235900_2") is None


def test_two_column_output_unchanged():
    status = _statuses("123|RUNNING\n124_1|PENDING\n")
    assert status == {"123": "RUNNING", "124_1": "PENDING"}
