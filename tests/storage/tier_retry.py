"""A parked tier copy must leave a bucket slot for other physical units."""
import os

from tests.storage.replication_tiering import configure, wait_for
from tests.storage.source_quarantine import Fixture


def main():
    source = Fixture()
    cold = Fixture(backend_file=os.environ['MOKYU_TEST_TIER_COLD_BACKEND'])
    configure(source, raw=True)
    configure(cold, raw=True)
    route = '/api/v1/buckets/' + source.bucket_id + '/tiering'
    payloads = [os.urandom(32000 + i) for i in range(3)]
    for i, payload in enumerate(payloads):
        source.put('item-' + str(i), payload)

    keys = {key.rsplit('/', 1)[-1]: key for key in source.keys()}
    ids = sorted(keys)
    assert len(ids) == 3
    missing = {keys[id_]: source.bytes(keys[id_]) for id_ in ids[:2]}
    try:
        for key in missing:
            source.backend.delete_object(Bucket=source.remote_bucket, Key=key)
        policy = dict(cold_storage=cold.store['id'], cool_after_seconds=1, observation_seconds=1,
                      promote_reads=1000, residency_seconds=1, parallelism=1, bytes_per_second=64 << 20)
        reply = source.session.put(source.web + route, headers=source.headers, json=dict(revision=0, policy=policy), timeout=30)
        reply.raise_for_status()

        def progress():
            return {row['id'].replace('-', ''): row for row in source.api(route + '/usage?unit=raw')}

        def healthy_moved():
            rows = progress()
            return (all(rows[i]['phase'] == 'copying' for i in ids[:2])
                    and rows[ids[2]]['cold_bytes'] > 0
                    and rows[ids[2]]['phase'] in ('retiring', None))

        wait_for(healthy_moved, 'healthy unit did not pass two unreadable sources at parallelism one')
    finally:
        for key, data in missing.items():
            source.bytes(key, data)
    wait_for(lambda: all(row['cold_bytes'] > 0 for row in progress().values()), 'parked units did not resume')
    for i, data in enumerate(payloads):
        source.read('item-' + str(i), data)
    print('PASS healthy unit moved during persistent source failures and both retries recovered')


if __name__ == '__main__':
    main()
