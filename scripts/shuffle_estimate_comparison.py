"""Compare one traced single-Exchange execution with its selected output."""
from collections import Counter
from statistics import median


def write_scenario(event, count_only):
    # Calibration frozen before this run, E02 uniform_off at 2 and 16 buckets.
    # Fit Y = coefficient * PLAIN value bytes + overhead * nonempty blocks.
    # Only COUNT(*) + SUM(BIGINT) with the original INT key was calibrated.
    if 'plain_bytes_at_row_cap' not in event:
        return {}
    raw = event['plain_bytes_at_row_cap']
    blocks = event['nonempty_blocks_upper']
    scenario = dict(plain_bytes_at_row_cap=raw, nonempty_blocks_upper=blocks,
                    state_plain_width=event['state_plain_width'])
    if count_only or event['key_plain_width'] != 4 or event['state_plain_width'] != 24:
        return scenario
    overhead = (79819 - 18428) / (64 - 8)
    coefficient = (18428 - 8 * overhead) / (1028 * 28)
    scenario.update(encoded_component=round(raw * coefficient), block_component=round(blocks * overhead),
                    modeled_bytes_at_caps=round(raw * coefficient + blocks * overhead))
    return scenario


def error(predicted, actual):
    delta = predicted - actual
    return dict(delta=delta, absolute=abs(delta), relative=delta / actual if actual else None)


def compare(request, producer_stage, events, count_only):
    """Never choose a winner by event order, round number or maximum generation."""
    trace = request.get('trace_parent')
    if not trace or request['state'] != 'succeeded':
        return dict(reason='unconfirmed-request')
    selected = [e for e in events if e['event'] == 'selected_hash_exchange'
                and e.get('query_id') == request['query_id']]
    if len(selected) != 1:
        return dict(reason='ambiguous-selection' if selected else 'missing-selection')
    output = selected[0]
    if output['trace_parent'] != trace or output['stage_id'] != producer_stage:
        return dict(reason='different-execution')
    if output['reason'] != 'selected':
        return dict(reason=output['reason'])
    if output.get('generation', 0) <= 0:
        return dict(reason='missing-generation')

    layouts = [e for e in events if e['event'] == 'partial_shuffle_bytes' and e['trace_parent'] == trace]
    groups = [e for e in events if e['event'] == 'partial_group_rows' and e['trace_parent'] == trace]
    if len(layouts) != 1 or len(groups) != 1:
        return dict(reason='ambiguous-plan' if layouts and groups else 'missing-plan')
    layout, group = layouts[0], groups[0]
    if 'buckets' not in layout:
        return dict(reason=layout['reason'])
    if layout['shuffle_id'] != output['shuffle_id'] or layout.get('buckets') != output['buckets']:
        return dict(reason='different-shuffle')
    if layout.get('scan_tasks') != output['selected_maps']:
        return dict(reason='different-map-domain')
    if any(group.get(k) != layout.get(k) for k in
           ('column_id', 'scan_tasks', 'upper_rows', 'estimated_rows', 'exact_rows')):
        return dict(reason='different-group')
    result = {k: output[k] for k in ('query_id', 'stage_id', 'exchange_id', 'output_port', 'generation',
                                    'shuffle_id', 'buckets', 'selected_maps', 'rows', 'stored_bytes')}
    result.update(reason='matched', group_ns=group['estimate_ns'], layout_ns=layout['estimate_ns'],
                  estimate_ns=group['estimate_ns'] + layout['estimate_ns'])
    point = layout.get('exact_rows', layout.get('estimated_rows'))
    result['row_kind'] = ('exact' if 'exact_rows' in layout else 'estimated' if point is not None
                          else layout['reason'])
    if point is not None:
        result['row_error'] = error(point, output['rows'])
    if 'upper_rows' in layout:
        result['row_slack'] = layout['upper_rows'] - output['rows']
    scenario = write_scenario(layout, count_only)
    result['write_scenario'] = scenario
    # The E03 model assumes both caps are reached. It is never a point estimate.
    if 'modeled_bytes_at_caps' in scenario:
        result['scenario_error'] = error(scenario['modeled_bytes_at_caps'], output['stored_bytes'])
    else:
        result['scenario_reason'] = layout.get('layout_reason', 'uncalibrated-layout')
    return result


def summarize(comparisons):
    matched = [c for c in comparisons if c['reason'] == 'matched']
    timings = [c['estimate_ns'] for c in matched]
    summary = dict(requests=len(comparisons), matched=len(matched),
                   selection_reasons=dict(Counter(c['reason'] for c in comparisons)),
                   row_kinds=dict(Counter(c['row_kind'] for c in matched)),
                   scenario_fallbacks=dict(Counter(c['scenario_reason'] for c in matched if 'scenario_reason' in c)),
                   median_estimate_ns=median(timings) if timings else None,
                   max_estimate_ns=max(timings, default=None))
    for key in ('row_error', 'scenario_error'):
        errors = [c[key] for c in matched if key in c]
        relative = [abs(e['relative']) for e in errors if e['relative'] is not None]
        summary[key] = dict(covered=len(errors), relative_samples=len(relative),
                            median_abs_relative=median(relative) if relative else None,
                            max_abs_relative=max(relative, default=None))
    return summary
