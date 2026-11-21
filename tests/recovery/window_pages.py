"""Writes proceed between restore preview pages and newer objects survive execution."""
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

from tests.recovery.source_repair import Database
from tests.storage.source_quarantine import Fixture, wait


def run():
    source, target = Fixture(), Fixture()
    db = Database()
    keys = [f'page/{i:03}' for i in range(136)]
    for key in keys:
        source.put(key, b'original')
    cut = source.cli('bucket', 'recovery-window', source.name, '--seconds', '86400')['latest_us']
    when = datetime.fromtimestamp(cut / 1_000_000, timezone.utc).isoformat()
    for key in (keys[0], keys[-2], keys[-1]):
        source.put(key, b'overwritten')

    def during_preview(args, writes):
        marker = source.arm('time-preview-between-pages')
        with ThreadPoolExecutor(max_workers=2) as pool:
            plan = pool.submit(source.cli, 'bucket', 'time-preview', source.name, when,
                               'prefix', '--key', 'page/', *args)
            try:
                wait(marker.with_suffix('.hit').exists, 'preview did not commit the first page', seconds=30)
                pending, = db.query("SELECT id FROM time_restore_plans WHERE source_bucket=%s AND digest=''",
                                    uuid.UUID(source.bucket_id))
                raw = pending['id']
                plan_id = str(raw if isinstance(raw, uuid.UUID) else uuid.UUID(bytes=raw))
                source.cli('bucket', 'time-restore', plan_id, '--digest', '', succeeds=False)
                started = time.monotonic()
                for f, k, v in writes:
                    pool.submit(f.put, k, v).result(timeout=10)
                print(f'PASS {len(writes)} writes during paused preview in {time.monotonic()-started:.3f}s', flush=True)
            finally:
                marker.unlink(missing_ok=True)
            return plan.result(timeout=45)

    in_place = during_preview(['--in-place'], [
        (source, keys[0], b'new first'), (source, keys[-2], b'new last'),
        (source, 'page/late', b'new key')])
    assert in_place['counts'] == {'skip': 133, 'replace': 2, 'conflict': 1}, in_place['counts']
    source.cli('bucket', 'time-restore', in_place['id'], '--digest', in_place['digest'])
    final = wait(lambda: (p if (p := source.cli('bucket', 'time-restore', in_place['id']))['phase'] == 'done'
                          else None), 'restore did not complete', seconds=90)
    assert final['counts'] == {'skip': 133, 'done': 1, 'conflict': 2}, final['counts']
    for key, data in [(keys[0], b'new first'), (keys[-2], b'new last'), (keys[-1], b'original'),
                      ('page/late', b'new key')]:
        source.read(key, data)

    copied = during_preview(['--target', target.name], [
        (source, 'page/later', b'new source'), (target, keys[-1], b'new destination')])
    assert copied['counts'] == {'add': 135, 'skip': 1}, copied['counts']
    target.read(keys[-1], b'new destination')
    print('PASS both buckets writable between pages; fixed source cut and per-key conflicts preserved')


if __name__ == '__main__':
    run()
