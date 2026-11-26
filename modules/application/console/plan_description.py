"""Read Stage summaries in the master's bounded diagnostic text, never Task samples."""
import re
import shlex


def stage_sections(text):
    return re.split(r'(?m)^stage ', text)[1:]


def task_count(section):
    counts = [int(line.split()[1]) for line in section.splitlines() if line.startswith('task_count ')]
    assert len(counts) == 1, section
    return counts[0]


def task_counts(text):
    counts = {int(section.split()[0]): task_count(section) for section in stage_sections(text)}
    header = re.search(r'(?m)^summary stages (\d+) tasks (\d+)$', text)
    assert header and len(counts) == int(header[1]) and sum(counts.values()) == int(header[2]), text
    return counts


def input_summaries(section):
    for line in section.splitlines():
        if line.startswith('input_summary '):
            fields = shlex.split(line)[1:]
            assert len(fields) % 2 == 0, line
            yield dict(zip(fields[::2], fields[1::2]))


def producer_stages(text, stage):
    section = next(s for s in stage_sections(text) if int(s.split()[0]) == stage)
    assert 'input_summary_records_omitted ' not in section, section
    return {int(row['producer_stage_id']) for row in input_summaries(section) if int(row['kind']) != 0}


def source_stages(text):
    return {int(s.split()[0]) for s in stage_sections(text)
            if any(int(row['source_records']) for row in input_summaries(s))}


def first_task_id(section):
    return int(next(line.split()[1] for line in section.splitlines() if line.startswith('task_id_envelope ')))
