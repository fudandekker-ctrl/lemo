#!/usr/bin/env python3
"""Conditional native S3 PUT and uncertain-outcome verification against Moto."""
from urllib.parse import parse_qs
import json
import concurrent.futures
import hashlib
import logging
import os
import pathlib
import subprocess
import sys
import tempfile
import threading
import time
import boto3
from botocore.auth import S3SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials
from moto.server import ThreadedMotoServer

def live_backend():
    """Opt-in dedicated empty backend; never delete result objects as qualification."""
    config_path = pathlib.Path(os.environ['LEMO_S3_WRITE_LIVE_CONFIG'])
    config = json.loads(config_path.read_text())
    assert config['private_instance'] is True
    bucket = config['bucket']
    assert bucket.startswith('lemo-io-') and len(bucket) > 24
    env = dict(os.environ, AWS_ACCESS_KEY_ID=config['access_key'], AWS_SECRET_ACCESS_KEY=config['secret_key'],
               AWS_REGION='us-east-1', LEMO_STORAGE_S3_ENDPOINT=config['endpoint'], LEMO_STORAGE_S3_SSL_ENABLED='false',
               LEMO_STORAGE_S3_URL_STYLE='path')
    env.pop('AWS_SESSION_TOKEN', None)
    client = boto3.client('s3', endpoint_url='http://' + config['endpoint'], region_name='us-east-1',
                          aws_access_key_id=config['access_key'], aws_secret_access_key=config['secret_key'])
    assert not client.list_buckets()['Buckets'], 'live validation requires an empty private instance'
    client.create_bucket(Bucket=bucket)
    report = pathlib.Path(config['report'])
    report.parent.mkdir(parents=True, exist_ok=True)
    cases = []
    succeeded = False
    try:
        with tempfile.TemporaryDirectory(prefix='live-s3-write-', dir=report.parent) as temporary:
            root = pathlib.Path(temporary)
            source = root / 'data'; payload = bytes(range(251)) * 60000; source.write_bytes(payload)
            other = root / 'other'; other.write_bytes(b'replacement-must-not-win')
            def run(mode, path, key, expected):
                result = subprocess.run([sys.argv[1], mode, str(path), 's3://' + bucket + '/' + key],
                                        env=env, capture_output=True, text=True, timeout=20)
                cases.append({'mode': mode, 'key': key, 'returncode': result.returncode, 'expected': expected})
                assert result.returncode == expected, (mode, result.returncode, result.stderr)
            run('engine-publish', source, 'data', 0)
            assert client.get_object(Bucket=bucket, Key='data')['Body'].read() == payload
            expected_token = hashlib.sha256(('s3://' + bucket + '/data').encode()).hexdigest()
            assert client.head_object(Bucket=bucket, Key='data')['Metadata']['cspark-publication'] == expected_token
            run('engine-publish', other, 'data', 2)
            run('engine-publish', source, 'data', 2)
            assert client.get_object(Bucket=bucket, Key='data')['Body'].read() == payload
            run('engine-concurrent', other, 'race', 0)
            run('engine-cancel-before', other, 'cancelled', 5)
            assert not client.list_multipart_uploads(Bucket=bucket).get('Uploads'), 'live multipart uploads leaked'
            assert set(x['Key'] for x in client.list_objects_v2(Bucket=bucket)['Contents']) == {'data', 'race'}
            succeeded = True
    finally:
        report.write_text(json.dumps({'status': 'passed' if succeeded else 'failed',
            'cases': cases, 'bucket': bucket, 'scope': 'dedicated live backend byte upload, receipt, conditional conflicts, concurrent shared-instance writer/reader, pre-cancel and multipart cleanup; not object-delete qualification or full SQL/reaper acceptance'}, indent=2))
    print('PASS dedicated live S3 upload; object-delete qualification not claimed')

if os.environ.get('LEMO_S3_WRITE_LIVE_CONFIG'):
    live_backend()
    sys.exit(0)

logging.getLogger('werkzeug').setLevel(logging.ERROR)
server = ThreadedMotoServer(ip_address='127.0.0.1', port=0, verbose=False)
server.start()
try:
    host, port = server.get_host_and_port()
    endpoint = f'http://{host}:{port}'
    env = dict(os.environ, LEMO_EXTENSION_DIRECTORY=sys.argv[2], AWS_ACCESS_KEY_ID='lemo-test', AWS_SECRET_ACCESS_KEY='lemo-test-secret',
               AWS_SESSION_TOKEN='test-session-token', AWS_REGION='us-east-1',
               LEMO_STORAGE_S3_ENDPOINT=f'{host}:{port}', LEMO_STORAGE_S3_SSL_ENABLED='false', LEMO_STORAGE_S3_URL_STYLE='path',
               LEMO_STORAGE_S3_CONDITIONAL_DELETE_SUPPORTED='true')
    s3 = boto3.client('s3', endpoint_url=endpoint, region_name='us-east-1',
                      aws_access_key_id='lemo-test', aws_secret_access_key='lemo-test-secret')
    s3.create_bucket(Bucket='lemo-test')
    original = server._server.app
    observed, all_requests, lock = [], [], threading.Lock()
    denied_aborts = set()
    cancelled_release = threading.Event()
    master_delay_done = False
    def instrument(environ, start_response):
        global master_delay_done
        path = environ.get('PATH_INFO', '')
        with lock:
            all_requests.append((environ['REQUEST_METHOD'], path))
        if environ.get('HTTP_X_AMZ_SECURITY_TOKEN') == 'test-session-token':
            authorization = environ['HTTP_AUTHORIZATION']
            signed_names = authorization.split('SignedHeaders=', 1)[1].split(',', 1)[0].split(';')
            headers = {name: environ[(name.upper().replace('-', '_') if name in ('content-length', 'content-type')
                                      else 'HTTP_' + name.upper().replace('-', '_'))] for name in signed_names}
            raw_uri = environ.get('RAW_URI') or environ.get('REQUEST_URI')
            assert raw_uri
            request = AWSRequest(method=environ['REQUEST_METHOD'], url=endpoint + raw_uri, headers=headers)
            request.context['timestamp'] = environ['HTTP_X_AMZ_DATE']
            signer = S3SigV4Auth(Credentials('lemo-test', 'lemo-test-secret', 'test-session-token'), 's3', 'us-east-1')
            canonical = signer.canonical_request(request)
            calculated = signer.signature(signer.string_to_sign(request, canonical), request)
            assert calculated == authorization.split('Signature=', 1)[1]
        if environ['REQUEST_METHOD'] == 'PUT' and environ.get('HTTP_X_AMZ_SECURITY_TOKEN') == 'test-session-token':
            assert environ.get('HTTP_IF_NONE_MATCH') == '*'
            assert environ.get('HTTP_AUTHORIZATION', '').startswith('AWS4-HMAC-SHA256 ')
            assert environ.get('HTTP_X_AMZ_SECURITY_TOKEN') == 'test-session-token'
            assert len(environ.get('HTTP_X_AMZ_CONTENT_SHA256', '')) == 64
            with lock:
                observed.append(path)
            if '/query-results/' in path and ('q' + b'remote-result-'.hex()) not in path and not master_delay_done:
                master_delay_done = True
                time.sleep(3.2)
            if '/query-results/' in path and ('q' + b'remote-result-cancel'.hex()) in path:
                pathlib.Path(result_env['LEMO_TEST_RESULT_MARKER']).touch()
                pathlib.Path(result_env['LEMO_TEST_RESULT_MARKER'] + '.' + path.rsplit('/', 1)[-1]).touch()
                deadline = time.monotonic() + 8
                while not pathlib.Path(result_env['LEMO_TEST_RESULT_RELEASE']).exists() and time.monotonic() < deadline:
                    time.sleep(0.01)
            if path.endswith('/uncertain') or path.endswith('/reserved-uncertain') or path.endswith('/worker-uncertain') or path.endswith('cancel-ack'):
                # The real API stores the object, but the caller sees a failure.
                result = original(environ, lambda status, headers, exc_info=None: None)
                try:
                    b''.join(result)
                finally:
                    if hasattr(result, 'close'):
                        result.close()
                if path.endswith('cancel-ack'):
                    pathlib.Path(str(source) + '.started').write_text('stored')
                    cancelled_release.wait(8)
                start_response('503 Service Unavailable', [('Content-Length', '0')])
                return [b'']
        if environ['REQUEST_METHOD'] == 'DELETE' and path.endswith('/receipt-race'):
            s3.put_object(Bucket='lemo-test', Key='receipt-race', Body=b'replaced-after-GET')
        if environ['REQUEST_METHOD'] == 'DELETE':
            query = parse_qs(environ.get('QUERY_STRING', ''))
            if 'uploadId' in query:
                assert len(query['uploadId']) == 1 and query['uploadId'][0], 'multipart abort requires exact upload ID'
                if path in denied_aborts:
                    start_response('503 Service Unavailable', [('Content-Length', '0')])
                    return [b'']
            else:
                assert environ.get('HTTP_IF_MATCH', '').startswith('"')
                assert environ.get('HTTP_IF_MATCH') != '*'
        if path.endswith('/denied'):
            body = b'private error details must not escape'
            start_response('403 Forbidden', [('Content-Length', str(len(body)))])
            return [body]
        result = original(environ, start_response)
        if path.endswith('/source-change') and environ['REQUEST_METHOD'] == 'PUT':
            source.write_bytes(b'x' * len(payload))
        return result
    server._server.app = instrument
    with tempfile.TemporaryDirectory(prefix='lemo-s3-write-') as directory:
        root = pathlib.Path(directory)
        result_env = dict(env, LEMO_STORAGE_RESULT_MODE='cluster', LEMO_STORAGE_RESULT_ROOT_URI='s3://lemo-test/query-results',
                          LEMO_TEST_RESULT_MARKER=str(root / 'result.started'), LEMO_TEST_RESULT_RELEASE=str(root / 'result.release'))
        result = subprocess.run([sys.argv[1], 'query-result', str(root / 'query-results'), 'unused'],
                                env=result_env, capture_output=True, text=True, timeout=20)
        assert result.returncode == 0, result.stderr
        assert not s3.list_objects_v2(Bucket='lemo-test', Prefix='query-results/').get('Contents'), 'result objects leaked'
        for mode, prefix in [('invalid', ''), ('cluster', ''), ('local', 's3://lemo-test/query-results')]:
            invalid_env = dict(env, LEMO_STORAGE_RESULT_MODE=mode, LEMO_STORAGE_RESULT_ROOT_URI=prefix)
            rejected = subprocess.run([sys.argv[1], 'query-result', str(root / ('invalid-' + mode)), 'unused'],
                                      env=invalid_env, capture_output=True, text=True, timeout=10)
            assert rejected.returncode != 0, 'invalid result storage configuration was accepted'
        payload = bytes(range(256)) * 1025
        source = root / 'source'; source.write_bytes(payload)
        other = root / 'other'; other.write_bytes(b'x' * len(payload))
        empty = root / 'empty'; empty.write_bytes(b'')
        def run(operation, path, key, expected=0, settings=env):
            result = subprocess.run([sys.argv[1], operation, str(path), 's3://lemo-test/' + key],
                                    env=settings, capture_output=True, text=True, timeout=20)
            assert result.returncode == expected, (operation, key, result.returncode, result.stderr)
            assert 'lemo-test-secret' not in result.stderr and 'test-session-token' not in result.stderr
            assert 'private error details' not in result.stderr
            return result
        s3.put_object(Bucket='lemo-test', Key='request-reclaim', Body=payload)
        s3.put_object(Bucket='lemo-test', Key='request-reclaim.unconfirmed', Body=b'keep-unconfirmed')
        s3.put_object(Bucket='lemo-test', Key='request-reclaim.head', Body=b'keep-committed')
        run('reclaim-request', source, 'request-reclaim')
        assert 'request-reclaim' not in {obj['Key'] for obj in s3.list_objects_v2(Bucket='lemo-test')['Contents']}
        assert s3.get_object(Bucket='lemo-test', Key='request-reclaim.unconfirmed')['Body'].read() == b'keep-unconfirmed'
        assert s3.get_object(Bucket='lemo-test', Key='request-reclaim.head')['Body'].read() == b'keep-committed'
        run('engine-publish', source, 'engine-small')
        assert s3.get_object(Bucket='lemo-test', Key='engine-small')['Body'].read() == payload
        assert len(s3.head_object(Bucket='lemo-test', Key='engine-small')['Metadata']['cspark-publication']) == 64
        run('engine-publish', other, 'engine-small', 2)
        assert s3.get_object(Bucket='lemo-test', Key='engine-small')['Body'].read() == payload
        run('engine-cancel-before', source, 'engine-before', 5)
        large = root / 'engine-large'; large.write_bytes(bytes(range(251)) * 60000)
        run('engine-publish', large, 'engine-large')
        assert s3.get_object(Bucket='lemo-test', Key='engine-large')['Body'].read() == large.read_bytes()
        run('engine-publish', large, 'engine-large', 2)
        assert s3.get_object(Bucket='lemo-test', Key='engine-large')['Body'].read() == large.read_bytes()
        run('engine-concurrent', source, 'engine-concurrent')
        assert not s3.list_multipart_uploads(Bucket='lemo-test').get('Uploads'), 'completed engine multipart leaked'
        run('engine-publish', large, 'engine-abort-failure')
        denied_aborts.add('/lemo-test/engine-abort-failure')
        run('engine-publish', large, 'engine-abort-failure', 3)
        assert s3.get_object(Bucket='lemo-test', Key='engine-abort-failure')['Body'].read() == large.read_bytes()
        abandoned = s3.list_multipart_uploads(Bucket='lemo-test').get('Uploads', [])
        assert len(abandoned) == 1 and abandoned[0]['Key'] == 'engine-abort-failure'
        denied_aborts.clear()
        # Fixture/operator cleanup only: production keeps uncertain ownership,
        # never declares a failed abort to be a harmless pre-dispatch conflict.
        for upload in abandoned:
            s3.abort_multipart_upload(Bucket='lemo-test', Key=upload['Key'], UploadId=upload['UploadId'])

        before_reserved = len(observed)
        for operation in ('reserved-missing', 'reserved-aborted', 'reserved-changed'):
            run(operation, source, operation, 1)
        assert len(observed) == before_reserved, 'invalid reservation dispatched PUT'
        run('reserved-ack-lost', source, 'reserved-ack-lost', 3)
        run('verify', source, 'reserved-ack-lost')
        run('reserved-success', source, 'reserved-success')
        run('reserved-reconcile', source, 'reserved-reconcile')
        run('reserved-uncertain', source, 'reserved-uncertain')
        assert observed.count('/lemo-test/reserved-uncertain') == 1
        remote = s3.head_object(Bucket='lemo-test', Key='reserved-uncertain')
        assert len(remote['Metadata']['cspark-publication']) == 64
        s3.put_object(Bucket='lemo-test', Key='reserved-foreign-evidence', Body=payload)
        run('reserved-foreign-evidence', source, 'reserved-foreign-evidence', 2)
        assert observed.count('/lemo-test/reserved-reconcile') == 1
        assert s3.get_object(Bucket='lemo-test', Key='reserved-reconcile')['Body'].read() == payload
        assert s3.get_object(Bucket='lemo-test', Key='reserved-success')['Body'].read() == payload
        s3.put_object(Bucket='lemo-test', Key='reserved-foreign', Body=payload)
        run('reserved-foreign', source, 'reserved-foreign', 2)
        assert s3.get_object(Bucket='lemo-test', Key='reserved-foreign')['Body'].read() == payload
        before_cancel = len(observed)
        run('cancel-before', root / 'does-not-exist', 'cancel-before', 5)
        assert len(observed) == before_cancel
        try:
            run('cancel-publish', source, 'cancel-ack', 3)
            assert pathlib.Path(str(source) + '.started').exists()
            assert observed.count('/lemo-test/cancel-ack') == 1
            assert s3.get_object(Bucket='lemo-test', Key='cancel-ack')['Body'].read() == payload
        finally:
            cancelled_release.set()
        run('verify', source, 'cancel-ack')
        for key, path in [("nested/space 'quote+%/数据", source), ('empty', empty), ('dot/../exact', source)]:
            result = run('publish', path, key)
            assert result.stdout.strip() == f'{path.stat().st_size} {hashlib.sha256(path.read_bytes()).hexdigest()}'
            assert s3.get_object(Bucket='lemo-test', Key=key)['Body'].read() == path.read_bytes()
            run('verify', path, key)
            run('publish', path, key, 2)  # Matching bytes are still a conflict, not proof of ownership.
            run('publish', other, key, 2)
            assert s3.get_object(Bucket='lemo-test', Key=key)['Body'].read() == path.read_bytes()
        run('verify', other, "nested/space 'quote+%/数据", 4)
        run('verify', source, 'empty', 4)
        run('verify', empty, "nested/space 'quote+%/数据", 4)
        run('verify', source, 'missing', 4)
        run('absent', source, 'missing')
        run('absent', source, 'empty', 4)
        run('absent', source, 'denied', 1)
        run('verify', source, 'denied', 1)
        run('publish', source, 'uncertain', 3)
        assert observed.count('/lemo-test/uncertain') == 1  # No blind automatic retry.
        run('verify', source, 'uncertain')
        run('publish', source, 'uncertain', 3)  # Fault wrapper also hides 412.
        assert s3.get_object(Bucket='lemo-test', Key='uncertain')['Body'].read() == payload
        def racer(path):
            return subprocess.run([sys.argv[1], 'publish', str(path), 's3://lemo-test/race'],
                                  env=env, capture_output=True, text=True, timeout=20)
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(racer, (source, other)))
        assert sorted(result.returncode for result in results) == [0, 2], results
        winner = (source, other)[next(i for i, result in enumerate(results) if result.returncode == 0)]
        assert s3.get_object(Bucket='lemo-test', Key='race')['Body'].read() == winner.read_bytes()
        run('publish', source, 'source-change', 3)
        assert s3.get_object(Bucket='lemo-test', Key='source-change')['Body'].read() == payload
        run('verify', source, 'source-change', 4)
        source.write_bytes(payload)
        # Unknown custom endpoints must not perform even a GET during removal.
        s3.put_object(Bucket='lemo-test', Key='capability-guard', Body=payload)
        for capability in (None, '', 'false', 'yes'):
            settings = dict(env)
            if capability is None:
                settings.pop('LEMO_STORAGE_S3_CONDITIONAL_DELETE_SUPPORTED')
            else:
                settings['LEMO_STORAGE_S3_CONDITIONAL_DELETE_SUPPORTED'] = capability
            before = len(all_requests)
            for operation in ('remove', 'remove-receipt'):
                guarded = root / 'guarded-source'
                guarded.write_bytes(payload)
                result = run(operation, guarded, 'capability-guard', 1, settings)
                assert 'LEMO_STORAGE_S3_CONDITIONAL_DELETE_SUPPORTED' in result.stderr
            assert len(all_requests) == before, 'disabled removal dispatched storage I/O'
            assert s3.get_object(Bucket='lemo-test', Key='capability-guard')['Body'].read() == payload
        # Explicit false also disables the built-in AWS endpoint before network I/O.
        settings = dict(env, LEMO_STORAGE_S3_CONDITIONAL_DELETE_SUPPORTED='false')
        settings.pop('LEMO_STORAGE_S3_ENDPOINT')
        assert 'conditional DELETE support is not enabled' in run('remove', source, 'unused', 1, settings).stderr
        run('remove', other, "nested/space 'quote+%/数据", 1)
        for key, path in [("nested/space 'quote+%/数据", source), ('empty', empty), ('dot/../exact', source)]:
            assert run('remove', path, key).stdout.strip() == 'removed'
            assert run('remove', path, key).stdout.strip() == 'absent'
            run('verify', path, key, 4)
        run('remove', source, 'denied', 1)
        def remove_receipt(key, data, expected=0):
            temporary = root / 'receipt-source'
            temporary.write_bytes(data)
            result = run('remove-receipt', temporary, key, expected)
            assert not temporary.exists()
            return result
        for key, data in [('receipt-binary', payload), ('receipt-empty', b'')]:
            s3.put_object(Bucket='lemo-test', Key=key, Body=data)
            assert remove_receipt(key, data).stdout.strip() == 'removed'
            assert remove_receipt(key, data).stdout.strip() == 'absent'
        s3.put_object(Bucket='lemo-test', Key='receipt-wrong', Body=payload)
        remove_receipt('receipt-wrong', b'x' * len(payload), 1)
        remove_receipt('receipt-wrong', b'', 1)
        assert s3.get_object(Bucket='lemo-test', Key='receipt-wrong')['Body'].read() == payload
        remove_receipt('denied', payload, 1)
        s3.put_object(Bucket='lemo-test', Key='receipt-race', Body=payload)
        assert 'changed before deletion' in remove_receipt('receipt-race', payload, 1).stderr
        assert s3.get_object(Bucket='lemo-test', Key='receipt-race')['Body'].read() == b'replaced-after-GET'
        s3.put_bucket_versioning(Bucket='lemo-test', VersioningConfiguration={'Status': 'Enabled'})
        run('publish', source, 'versioned')
        assert 'versioned object' in run('remove', source, 'versioned', 1).stderr
        assert 'versioned object' in remove_receipt('versioned', payload, 1).stderr
        assert 'versioned object' in run('absent', source, 'versioned', 1).stderr
        assert s3.get_object(Bucket='lemo-test', Key='versioned')['Body'].read() == payload
        before = len(observed)
        bad = dict(env); bad.pop('AWS_SECRET_ACCESS_KEY')
        run('publish', source, 'no-credentials', 1, bad)
        bad = dict(env, LEMO_STORAGE_S3_ENDPOINT='user:secret@example.com')
        run('publish', source, 'bad-endpoint', 1, bad)
        alias = root / 'alias'; alias.symlink_to(source)
        run('publish', alias, 'symlink', 1)
        assert len(observed) == before
    print('PASS conditional create, binary/empty/exact keys, race, unknown outcome reconciliation, session signing and fail-closed configuration')
finally:
    server.stop()
