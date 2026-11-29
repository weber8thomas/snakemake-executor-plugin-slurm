"""get_account must not pass shell syntax to sacct (no shell is used)."""

from unittest.mock import MagicMock, patch

from snakemake_executor_plugin_slurm.accounts import get_account


def _run(output):
    with patch(
        "snakemake_executor_plugin_slurm.accounts.subprocess.check_output",
        return_value=output,
    ) as co:
        account = get_account(MagicMock())
    return account, co.call_args[0][0]


def test_no_pipe_in_sacct_arguments():
    _, cmd = _run("  korbel \n  korbel\n")
    assert "|" not in cmd and "tail" not in cmd
    assert cmd[0] == "sacct"


def test_last_non_empty_line_is_used():
    account, _ = _run("  other\n  korbel \n\n")
    assert account == "korbel"


def test_no_recent_jobs_gives_none():
    account, _ = _run("")
    assert account is None


def test_none_account_gives_none():
    account, _ = _run("  none\n")
    assert account is None
