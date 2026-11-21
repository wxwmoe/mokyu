"""A skipped destination does not require healthy source bytes."""
import os
from datetime import datetime, timezone

from pathlib import Path
from tests.storage.source_quarantine import Fixture, wait


def run():
    f = Fixture()
    f.cli('bucket', 'recovery-window', f.name, '--seconds', '3600')
    f.put('original', os.urandom(32768))
    physical, = wait(f.keys, 'source was never written')
    if f.backend:
        f.backend.delete_object(Bucket=f.remote_bucket, Key=physical)
    else:
        Path(physical).unlink()
    scope = f.scope()
    f.finished(f.execute('quarantine', f.preview('quarantine', scope)))
    f.put('other', b'available')
    cut = f.cli('bucket', 'recovery-window', f.name)['latest_us']
    when = datetime.fromtimestamp(cut / 1_000_000, timezone.utc).isoformat()

    def preview(prefix):
        return f.cli('bucket', 'time-preview', f.name, when, 'bucket', '--target-prefix', prefix)

    missing = preview('empty/')
    assert missing['counts'] == {'missing': 1, 'add': 1}, missing
    f.cli('bucket', 'time-restore', missing['id'], '--digest', missing['digest'], succeeds=False)
    f.put('saved/original', b'keep existing')
    plan = preview('saved/')
    assert plan['counts'] == {'skip': 1, 'add': 1}, plan
    f.cli('bucket', 'time-restore', plan['id'], '--digest', plan['digest'])
    wait(lambda: f.cli('bucket', 'time-restore', plan['id'])['phase'] == 'done', 'restore stalled')
    f.read('saved/original', b'keep existing')
    f.read('saved/other', b'available')
    print('PASS skipped unavailable source and restored healthy sibling; required missing source blocked')


if __name__ == '__main__':
    run()
