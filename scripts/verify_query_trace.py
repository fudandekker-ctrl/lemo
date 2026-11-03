"""Acceptance checks for a completed, isolated trace-contract fixture."""
import json
from collections import Counter
from summarize_query_trace import summarize_root


def verify_trace_contract(directory,worker_root):
    result=summarize_root(directory,[worker_root])
    (directory/'query-trace.json').write_text(json.dumps(result,indent=2)+'\n')
    assert result['complete'],result['findings']
    assert result['queries'],'no distributed query recorded'
    requests=result['requests'];states=Counter(row['outcome'] for row in requests)
    assert states['succeeded'] and states['failed'] and states['cancelled'],states
    assert any(row['delivery'] in ('disconnected','transport_error','process_exit') for row in requests),'disconnect not recorded'
    assert any(row.get('sqlstate')=='42601' for row in requests),'parse error absent'
    assert any(row.get('sqlstate')=='57014' for row in requests),'cancel SQLSTATE absent'
    assert any(row['message']==ord('E') for row in requests),'extended Execute absent'
    assert len(result['finalized_backends'])==len(list(directory.glob('frontend-*.jsonl'))),'backend footer absent'
    assert any(event['cat'].startswith('worker:') for event in result['traceEvents']),'Worker phases absent'
    evidence=dict(status='passed',end_to_end_complete=True,query_count=len(result['queries']),
                  request_count=len(requests),outcomes=dict(states),findings=result['findings'])
    (directory/'trace-contract-verification.json').write_text(json.dumps(evidence,indent=2)+'\n')
    return evidence
