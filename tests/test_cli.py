"""
Unit tests for CLI commands: info, simulate, benchmark.
"""

import argparse
from agent_crdt_sync.cli import cmd_info, cmd_simulate, cmd_benchmark


def test_cli_info():
    args = argparse.Namespace()
    ret = cmd_info(args)
    assert ret == 0


def test_cli_simulate():
    args = argparse.Namespace(agents=3, ops=2, partition=False)
    ret = cmd_simulate(args)
    assert ret == 0


def test_cli_simulate_with_partition():
    args = argparse.Namespace(agents=4, ops=2, partition=True)
    ret = cmd_simulate(args)
    assert ret == 0


def test_cli_benchmark():
    args = argparse.Namespace(rounds=50)
    ret = cmd_benchmark(args)
    assert ret == 0
