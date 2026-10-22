import unittest
from http_observer import HttpObserver, counter_delta


class ObserverTest(unittest.TestCase):
    def test_complete_and_partial(self):
        def app(env, start):
            start('200 OK', [])
            yield b'abc'
            yield b'de'
        observer = HttpObserver(app)
        before = observer.snapshot()
        response = observer({'REQUEST_METHOD': 'GET', 'PATH_INFO': '/a.parquet'}, lambda *args: None)
        self.assertEqual(next(response), b'abc')
        with self.assertRaises(RuntimeError):
            observer.snapshot()
        response.close()
        partial = observer.snapshot()['parquet_GET']
        self.assertEqual((partial['requests'], partial['body_bytes'], partial['failed']), (1, 3, 1))
        self.assertEqual(b''.join(observer({'REQUEST_METHOD': 'GET', 'PATH_INFO': '/a.parquet'}, lambda *args: None)), b'abcde')
        delta = counter_delta(before, observer.snapshot())['parquet_GET']
        self.assertEqual((delta['requests'], delta['body_bytes'], delta['failed']), (2, 8, 1))
        self.assertGreater(delta['elapsed_ns'], 0)

    def test_client_labels_do_not_expose_credentials(self):
        def app(env, start):
            start('200 OK', [])
            return [b'x']
        observer = HttpObserver(app, {'known-id': 'worker-0'})
        for identifier in ('known-id', 'unlisted-sensitive-id'):
            list(observer({'REQUEST_METHOD': 'GET', 'PATH_INFO': '/data.parquet',
                           'HTTP_AUTHORIZATION': 'AWS4-HMAC-SHA256 Credential=' + identifier + '/scope, Signature=secret'},
                          lambda *args: None))
        result = observer.snapshot()
        self.assertEqual(set(result), {'worker-0/parquet_GET', 'unknown/parquet_GET'})
        self.assertNotIn('secret', str(result))
        self.assertNotIn('sensitive', str(result))

    def test_error_status(self):
        def app(env, start):
            start('404 Not Found', [])
            return [b'error']
        observer = HttpObserver(app)
        list(observer({'REQUEST_METHOD': 'GET', 'PATH_INFO': '/metadata'}, lambda *args: None))
        self.assertEqual(observer.snapshot()['metadata_or_control_GET']['failed'], 1)

    def test_exception(self):
        def app(env, start):
            raise ValueError('failure')
        observer = HttpObserver(app)
        with self.assertRaises(ValueError):
            list(observer({}, lambda *args: None))
        self.assertEqual(observer.snapshot()['metadata_or_control_UNKNOWN']['failed'], 1)


if __name__ == '__main__':
    unittest.main()
