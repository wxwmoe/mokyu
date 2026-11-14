"""Purging a bucket releases its restore points and plans in either direction."""
import uuid
from datetime import datetime, timezone

from tests.recovery.source_repair import Database
from tests.storage.source_quarantine import Fixture, wait


def setup(bucket):
    bucket.cli('bucket', 'recovery-window', bucket.name, '--seconds', '2592000')
    bucket.put('original', b'first')
    cut = bucket.cli('bucket', 'recovery-window', bucket.name)['latest_us']
    bucket.put('original', b'second')
    return datetime.fromtimestamp(cut / 1_000_000, timezone.utc).isoformat()


def preview(bucket, when, target):
    return bucket.cli('bucket', 'time-preview', bucket.name, when, 'object', '--key',
                      'original', '--target', target.name, '--target-prefix', 'saved/')


def run():
    source, neighbor = Fixture(), Fixture()
    when, other_time = setup(source), setup(neighbor)
    outbound = preview(source, when, neighbor)
    inbound = preview(neighbor, other_time, source)
    unrelated = preview(neighbor, other_time, neighbor)
    assert all(p['counts'] == {'add': 1} for p in (outbound, inbound, unrelated))
    source.api('/api/v1/account/reauth', dict(password=source.password), expected=204)
    path = '/api/v1/buckets/' + source.bucket_id + '/purge'
    confirmation = source.api(path + '/preview', {})['confirmation']
    task = source.api(path, dict(confirm_name=source.name, confirmation=confirmation))
    source.finished(task, seconds=180)

    db = Database()
    for table in ('bucket_time_windows', 'object_time_points', 'time_retained_streams', 'streams'):
        assert not db.query('SELECT 1 FROM ' + table + ' WHERE bucket_id=%s', uuid.UUID(source.bucket_id))
    for item in (inbound, outbound):
        assert not db.query('SELECT 1 FROM time_restore_plans WHERE id=%s', uuid.UUID(item['id']))
    assert all(b['id'] != source.bucket_id for b in source.cli('bucket', 'list'))
    neighbor.cli('bucket', 'time-restore', unrelated['id'], '--digest', unrelated['digest'])
    wait(lambda: neighbor.cli('bucket', 'time-restore', unrelated['id'])['phase'] == 'done',
         'the neighboring bucket lost its unrelated plan')
    neighbor.read('saved/original', b'first')
    print('PASS purged a 30-day window and both related plans; neighboring restore succeeded')


if __name__ == '__main__':
    run()
