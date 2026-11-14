"""A failed restore item or a temporary result-write error leaves other work usable."""
from datetime import datetime, timezone

from tests.storage.source_quarantine import Fixture, wait


def run():
    source, target = Fixture(), Fixture()
    source.put('a-large', b'x' * 8192)
    source.put('b-small', b'ok')
    cut = source.cli('bucket', 'recovery-window', source.name, '--seconds', '3600')['latest_us']
    when = datetime.fromtimestamp(cut / 1_000_000, timezone.utc).isoformat()
    target.cli('quota', 'set', 'bucket', target.bucket_id, '-', value={
        'logical_bytes_limit': '32', 'inflight_bytes_limit': None, 'bucket_count_limit': None,
    })

    def finish(plan):
        def completed():
            current = source.cli('bucket', 'time-restore', plan['id'])
            return current if current['phase'] == 'done' else None
        return wait(completed, 'restore did not finish', seconds=120)

    def start(plan):
        source.cli('bucket', 'time-restore', plan['id'], '--digest', plan['digest'])

    plan = source.cli('bucket', 'time-preview', source.name, when, 'bucket', '--target', target.name)
    start(plan)
    result = finish(plan)
    assert result['counts'] == {'done': 1, 'failed': 1}, result
    items = {i['key']: i for i in result['items']}
    assert items['a-large']['failure_code'] == 'quota', items['a-large']
    assert 'failure_code' not in items['b-small']
    target.read('b-small', b'ok')

    target.cli('quota', 'set', 'bucket', target.bucket_id, '-', value={
        'logical_bytes_limit': None, 'inflight_bytes_limit': None, 'bucket_count_limit': None,
    })
    retry = source.cli('bucket', 'time-preview', source.name, when, 'object', '--key', 'a-large',
                       '--target', target.name)
    start(retry)
    assert finish(retry)['counts'] == {'done': 1}
    target.read('a-large', b'x' * 8192)

    plan = source.cli('bucket', 'time-preview', source.name, when, 'object', '--key', 'b-small',
                      '--target', target.name, '--target-prefix', 'copy/')
    target.put('copy/b-small', b'newer')
    timeout = source.arm('time-restore-result-timeout')
    try:
        start(plan)
        wait(timeout.with_suffix('.hit').exists, 'conflict was never recorded')
    finally:
        timeout.unlink(missing_ok=True)
    assert finish(plan)['counts'] == {'conflict': 1}
    target.read('copy/b-small', b'newer')
    print('PASS quota failure isolated, fresh preview recovered object, conflict survived result-write timeout')


if __name__ == '__main__':
    run()
