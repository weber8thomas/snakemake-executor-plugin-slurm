"""Group arguments must reach the job-internal Snakemake process.

The job-internal process (``--executor slurm-jobstep --jobs 1``) has to
rebuild the group job that the main process submitted. If ``--groups`` and
``--group-components`` are not forwarded, components merged by the main
process fall apart into separate jobs inside the allocation, and these are
executed one after another (see issues #469 and #495).
"""

import shlex
from unittest.mock import MagicMock, patch

import immutables
from snakemake.settings.types import GroupSettings
from snakemake.spawn_jobs import SpawnedJobArgsFactory

from snakemake_executor_plugin_slurm import common_settings


def test_common_settings_pass_group_args():
    assert common_settings.pass_group_args is True


def _general_args(group_settings: GroupSettings) -> list:
    workflow = MagicMock()
    workflow.group_settings = group_settings
    workflow.storage_settings.shared_fs_usage = set()
    workflow.remote_exec = False
    factory = SpawnedJobArgsFactory(workflow)
    # Neutralise everything that is unrelated to group handling.
    with patch.multiple(
        SpawnedJobArgsFactory,
        workflow_property_to_arg=MagicMock(return_value=""),
        get_storage_provider_args=MagicMock(return_value=[]),
        get_set_resources_args=MagicMock(return_value=[]),
        get_default_storage_provider_args=MagicMock(return_value=""),
        get_resource_scopes_arg=MagicMock(return_value=""),
        get_configfiles_arg=MagicMock(return_value=""),
        get_shared_fs_usage_arg=MagicMock(return_value=""),
    ):
        return shlex.split(
            factory.general_args(executor_common_settings=common_settings)
        )


def test_group_components_forwarded_to_job_internal_snakemake():
    args = _general_args(
        GroupSettings(
            overwrite_groups=immutables.Map({"sleeper": "sleepers"}),
            group_components=immutables.Map({"sleepers": 8}),
        )
    )
    assert args[args.index("--groups") + 1] == "sleeper=sleepers"
    assert args[args.index("--group-components") + 1] == "sleepers=8"


def test_no_group_args_when_none_given():
    args = _general_args(GroupSettings())
    assert "--groups" not in args
    assert "--group-components" not in args


def _executor_stub():
    from snakemake_executor_plugin_slurm import Executor

    return Executor.__new__(Executor)


def test_group_job_gets_allocation_width_as_cores():
    executor = _executor_stub()
    job = MagicMock()
    job.is_group.return_value = True
    job.threads = 4
    with patch(
        "snakemake_interface_executor_plugins.executors.remote."
        "RemoteExecutor.get_job_args",
        return_value="--target-jobs x --cores all",
    ):
        args = shlex.split(executor.get_job_args(job))
    # argparse keeps the last occurrence
    assert args[len(args) - 1 - args[::-1].index("--cores") + 1] == "4"


def test_single_job_cores_unchanged():
    executor = _executor_stub()
    job = MagicMock()
    job.is_group.return_value = False
    job.threads = 4
    with patch(
        "snakemake_interface_executor_plugins.executors.remote."
        "RemoteExecutor.get_job_args",
        return_value="--target-jobs x --cores all",
    ):
        args = executor.get_job_args(job)
    assert args == "--target-jobs x --cores all"
