"""Run an E2E workflow in pytest and checkpoint the selected case results."""
import json
import os
from pathlib import Path
import sys

import pytest

from e2e_case_selection import WORKFLOW_CASE_MODES, workflow_commands


class Results:
    def __init__(self, path, name, command, *, workflows=None):
        self.path = path
        self.name = name
        self.command = command
        self.workflows = workflows
        self.cases = {}

    def save(self):
        if self.path:
            temporary = self.path.with_suffix('.tmp')
            temporary.write_text(json.dumps(list(self.cases.values())), encoding='utf-8')
            temporary.replace(self.path)

    @pytest.fixture(scope='session')
    def e2e_command(self):
        return self.command

    def pytest_generate_tests(self, metafunc):
        if self.workflows is not None and 'e2e_command' in metafunc.fixturenames:
            metafunc.parametrize('e2e_command', list(self.workflows.values()),
                                 ids=list(self.workflows), scope='session')

    def pytest_collection_finish(self, session):
        for item in session.items:
            self.cases[item.nodeid] = {'name': item.nodeid, 'status': 'not-run', 'seconds': 0}
        self.save()

    def pytest_runtest_logstart(self, nodeid, location):
        self.cases[nodeid]['status'] = 'running'
        self.save()

    @pytest.hookimpl(hookwrapper=True)
    def pytest_runtest_makereport(self, item, call):
        outcome = yield
        report = outcome.get_result()
        if report.when == 'call':
            item._lemo_case_failed = report.failed or report.skipped

    def pytest_runtest_logreport(self, report):
        case = self.cases[report.nodeid]
        case['seconds'] += report.duration
        if report.user_properties:
            case['properties'] = dict(report.user_properties)
        if report.failed:
            case['status'] = 'failed'
            failure = f'{report.when}: {report.longrepr}'
            case['detail'] = '\n'.join(filter(None, [case.get('detail'), failure]))
        elif report.skipped and case['status'] != 'failed':
            case['status'] = 'skipped'
            case['detail'] = str(report.longrepr)
        self.save()

    def pytest_runtest_logfinish(self, nodeid, location):
        case = self.cases[nodeid]
        if case['status'] == 'running':
            case['status'] = 'passed'
        self.save()


def main():
    name, mode, *command = sys.argv[1:]
    if not command or not name.replace('_', '').isalnum() or mode not in ('--', '--pytest', *WORKFLOW_CASE_MODES):
        raise SystemExit('Usage: run_e2e_pytest.py ENTRY MODE ARGS; use --pytest, --scenario, --cases, --subcases or --')
    workflows = None
    test = str(Path(__file__).with_name('e2e_workflow_cases.py'))
    if mode == '--pytest':
        test, *command = command
        if len(command) >= 2 and command[-2] == '--case':
            test += '[' + command[-1] + ']'
            command = command[:-2]
    else:
        selected = None
        if len(command) >= 2 and command[-2] == '--select-case':
            selected = command[-1]
            command = command[:-2]
        workflows = workflow_commands(name, mode, command)
        if selected is not None:
            if selected not in workflows:
                raise SystemExit(f'Unknown {name} case: {selected}')
            workflows = {selected: workflows[selected]}
    directory = os.environ.get('LEMO_PYTEST_REPORT_DIR')
    pytest_args = ['-s', '-p', 'no:cacheprovider', test]
    checkpoint = None
    if directory:
        path = Path(directory)
        path.mkdir(parents=True, exist_ok=True)
        pytest_args += ['--junitxml', str(path / (name + '.xml'))]
        checkpoint = path / (name + '.json')
    os.environ['PYTEST_DISABLE_PLUGIN_AUTOLOAD'] = '1'
    os.environ.pop('PYTEST_ADDOPTS', None)
    return pytest.main(pytest_args, plugins=[Results(checkpoint, name, command, workflows=workflows)])


if __name__ == '__main__':
    sys.exit(main())
