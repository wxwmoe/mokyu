"""Keep raw Multipart checkpoints and verified targets across a bucket pause."""
import os

from tests.storage.replication_tiering import configure, wait_for
from tests.storage.source_quarantine import Fixture


def check(boundary, change_policy=False):
    source = Fixture()
    cold = Fixture(backend_file=os.environ['MOKYU_TEST_TIER_COLD_BACKEND'])
    configure(source, raw=True)
    configure(cold, raw=True)
    profile = cold.cli('storage', 'profile', 'show', cold.name)
    profile['min_storage_duration'] = '30d'
    cold.cli('storage', 'profile', 'set', cold.name, '-', value=profile)
    multipart = boundary == 'tier-part-written'
    data = os.urandom((17 << 20) if multipart else 32768)
    source.put('photo', data)
    route = '/api/v1/buckets/' + source.bucket_id + '/tiering'
    policy = dict(cold_storage=cold.store['id'], cool_after_seconds=1, observation_seconds=1,
                  promote_reads=1000, residency_seconds=1, parallelism=1, bytes_per_second=64 << 20)

    def save():
        revision = source.api(route)['revision']
        response = source.session.put(source.web + route, headers=source.headers,
                                      json=dict(revision=revision, policy=policy), timeout=30)
        response.raise_for_status()

    def change(action):
        return source.api(route + '/state', dict(revision=source.api(route)['revision'], action=action))

    def usage():
        row, = source.api(route + '/usage?unit=raw')
        return row

    def uploads():
        return [(u['Key'], u['UploadId']) for u in cold.backend.list_multipart_uploads(
            Bucket=cold.remote_bucket, Prefix=cold.prefix).get('Uploads', [])]

    marker = source.arm(boundary)
    try:
        save()
        wait_for(lambda: marker.with_suffix('.hit').exists(), 'copy did not reach ' + boundary)
        change('pause')
        marker.unlink()
        expected = 'copying' if multipart else 'verified'
        wait_for(lambda: usage()['phase'] == expected and usage()['cold_bytes'] > 0, 'copy receipt was not retained')
        if multipart:
            original, = uploads()
            target_key = original[0]
        else:
            target_key, = cold.keys()
        if change_policy:
            policy['cool_after_seconds'] = 86400
            save()
        # A verified target can switch directly. A partial target must retain its upload ID.
        marker = source.arm(boundary)
        change('resume')
        if change_policy:
            wait_for(lambda: usage()['phase'] == 'discarding', 'changed policy published the old target')
            assert usage()['hot_bytes'] == len(data) and target_key in cold.keys()
        else:
            if multipart:
                wait_for(lambda: marker.with_suffix('.hit').exists(), 'copy did not resume its next part')
                assert uploads() == [original]
                marker.unlink()
            wait_for(lambda: usage()['phase'] == 'retiring', 'original target did not become current')
            assert cold.keys() == [target_key]
            if not multipart:
                assert not marker.with_suffix('.hit').exists()
        source.read('photo', data)
    finally:
        marker.unlink(missing_ok=True)
    print('PASS', boundary, 'changed policy' if change_policy else 'unchanged policy', flush=True)


if __name__ == '__main__':
    check('tier-copy-verified')
    check('tier-part-written')
    check('tier-copy-verified', change_policy=True)
