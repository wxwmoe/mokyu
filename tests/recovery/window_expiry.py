"""Due recovery windows of different lengths each release superseded restore points."""
import time
import uuid

from tests.recovery.source_repair import Database
from tests.storage.source_quarantine import Fixture, wait


def run():
    db = Database()
    owners = []
    for days in (30, 1):
        bucket = Fixture()
        bucket.cli('bucket', 'recovery-window', bucket.name, '--seconds', str(days * 86400))
        bucket.put('original', b'first')
        bucket.put('original', b'second')
        bucket_id = uuid.UUID(bucket.bucket_id)
        now = time.time_ns() // 1000
        floor = now - days * 86_400 * 1_000_000
        db.query("UPDATE object_time_points SET seen_us=%s WHERE bucket_id=%s", floor - 1, bucket_id)
        db.query("UPDATE bucket_time_windows SET floor_us=%s WHERE bucket_id=%s", floor - 90_000_000, bucket_id)
        owners.append(bucket_id)

    def expired():
        return all(db.query("SELECT count(*) AS n FROM object_time_points WHERE bucket_id=%s", b)[0]['n'] == 1
                   and db.query("SELECT count(*) AS n FROM time_retained_streams WHERE bucket_id=%s", b)[0]['n'] == 0
                   for b in owners)

    wait(expired, 'a due bucket was left behind by a longer recovery window', seconds=60)
    print('PASS both 30-day and one-day windows retained their anchor and released old charges')


if __name__ == '__main__':
    run()
