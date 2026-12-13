"""Interpret script-backed E2E case declarations without importing pytest."""

import os
from pathlib import Path


def resident_case_id(arguments):
    if len(arguments) > 1 and Path(arguments[1]).name == 'test_pg_resident.py' and '--case' in arguments[2:]:
        return arguments[arguments.index('--case', 2) + 1]
    return None


WORKFLOW_CASE_MODES = ('--cases', '--subcases', '--scenario', '--fallback-workflow')
MASTER_SCAN_INPUTS = ('LEMO_MASTER_SCAN_Q55_SOURCE', 'LEMO_MASTER_SCAN_DAILY_SOURCE')


def workflow_commands(entry, mode, arguments):
    if mode == '--scenario':
        case_id, separator, *command = arguments
        if not case_id or separator != '--' or not command:
            raise ValueError('Expected a scenario ID and workflow command')
        return {case_id: command}
    if mode == '--fallback-workflow':
        case_id, expanded_mode, *arguments = arguments
        if expanded_mode != '--cases':
            raise ValueError('A master scan replay fallback requires --cases')
        if any(os.environ.get(key) for key in MASTER_SCAN_INPUTS):
            return {case_id: arguments[arguments.index('--') + 1:]}
        mode = expanded_mode
    if mode in ('--cases', '--subcases'):
        separator = arguments.index('--')
        case_ids, command = arguments[:separator], arguments[separator + 1:]
        if not case_ids or not command or len(case_ids) != len(set(case_ids)):
            raise ValueError('Expected unique E2E case IDs and a workflow command')
        selector = '--subcase' if mode == '--subcases' else '--case'
        return {case_id: [*command, selector, case_id] for case_id in case_ids}
    if mode != '--':
        raise ValueError(f'Unknown E2E workflow mode: {mode}')
    return {resident_case_id(arguments) or entry: arguments}


def declared_workflow_cases(command):
    """Return IDs that can be selected without passing arguments to a legacy script."""
    for index, argument in enumerate(command):
        if Path(argument).name == 'run_e2e_pytest.py':
            entry, mode, *arguments = command[index + 1:]
            if mode in WORKFLOW_CASE_MODES or (mode == '--' and resident_case_id(arguments)):
                return tuple(workflow_commands(entry, mode, arguments))
            break
    return ()
