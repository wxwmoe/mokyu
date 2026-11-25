"""Check bounded reference scans through the tiering API and scheduler on isolated PostgreSQL."""
import os
from pathlib import Path

import psycopg

from tests.storage.replication_tiering import configure, wait_for
from tests.storage.source_quarantine import Fixture


def add_owners(db, source, first, last, object_key=None):
    db.execute("TRUNCATE peers")
    db.execute("INSERT INTO peers SELECT uuidv7(), %s || '-' || n FROM generate_series(%s::int,%s::int) n",
               (source.name, first, last))
    db.execute("INSERT INTO buckets(id,name,storage_id) SELECT id,name,%s FROM peers", (source.store['id'],))
    db.execute("""INSERT INTO bucket_tiering(bucket_id,hot_storage,cold_storage,cold_domain,cold_space,
                 policy,revision,state,observed_since)
                 SELECT p.id,t.hot_storage,t.cold_storage,t.cold_domain,t.cold_space,t.policy,t.revision,
                 t.state,t.observed_since FROM peers p CROSS JOIN bucket_tiering t WHERE t.bucket_id=%s""",
               (source.bucket_id,))
    # Only the original bucket should schedule. All owners still participate in eligibility.
    db.execute("""INSERT INTO tier_scans(bucket_id,revision,unit,after_id,next_scan)
                 SELECT t.bucket_id,t.revision,2,'00000000-0000-0000-0000-000000000000',extract(epoch from now())::bigint+3600
                 FROM bucket_tiering t JOIN peers p ON p.id=t.bucket_id""")
    db.execute("""INSERT INTO streams(bucket_id,object_key,stream_type,state,size,etag,payload_type)
                 SELECT p.id,s.object_key,'object','ready',s.size,s.etag,'raw' FROM peers p
                 CROSS JOIN streams s WHERE s.bucket_id=%s AND (%s::text IS NULL OR s.object_key=%s)""",
               (source.bucket_id, object_key, object_key))
    db.execute("""INSERT INTO raw_ranges(stream_id,offset_bytes,length,source_id,source_offset)
                 SELECT s.id,r.offset_bytes,r.length,r.source_id,r.source_offset
                 FROM streams s JOIN peers p ON p.id=s.bucket_id
                 JOIN objects o ON o.bucket_id=%s AND o.object_key=s.object_key
                 JOIN raw_ranges r ON r.stream_id=o.stream_id""", (source.bucket_id,))
    db.execute("""INSERT INTO objects(bucket_id,object_key,stream_id,write_token)
                 SELECT s.bucket_id,s.object_key,s.id,uuidv7() FROM streams s JOIN peers p ON p.id=s.bucket_id""")


def main():
    source = Fixture()
    cold = Fixture(backend_file=os.environ['MOKYU_TEST_TIER_COLD_BACKEND'])
    configure(source, raw=True)
    configure(cold, raw=True)
    for i in range(16):
        source.put('unit-' + str(i), os.urandom(1024 + i))
    route = '/api/v1/buckets/' + source.bucket_id + '/tiering'
    policy = dict(cold_storage=cold.store['id'], cool_after_seconds=5, observation_seconds=1,
                  promote_reads=1000, residency_seconds=1, parallelism=4, bytes_per_second=64 << 20)
    result = source.session.put(source.web + route, headers=source.headers, json=dict(revision=0, policy=policy), timeout=30)
    result.raise_for_status()
    with psycopg.connect(Path(os.environ['MOKYU_TEST_DATABASE_FILE']).read_text().strip(), autocommit=True) as db:
        with db.transaction():
            db.execute("""INSERT INTO tier_scans(bucket_id,revision,unit,after_id,next_scan)
                         SELECT bucket_id,revision,2,'00000000-0000-0000-0000-000000000000',
                         extract(epoch from now())::bigint+3600 FROM bucket_tiering WHERE bucket_id=%s
                         ON CONFLICT(bucket_id) DO UPDATE SET next_scan=excluded.next_scan""", (source.bucket_id,))
            db.execute("CREATE TEMP TABLE peers(id uuid PRIMARY KEY,name text NOT NULL)")
            add_owners(db, source, 1, 64)

        def candidates():
            return {r['id']: r['reason'] for r in source.api(route + '/units?unit=raw&limit=16')}

        wait_for(lambda: list(candidates().values()) == ['eligible'] * 16, '16 units with 65 owners each were rejected')
        peer, = db.execute("SELECT id FROM peers LIMIT 1").fetchone()
        db.execute("UPDATE bucket_tiering SET state='paused' WHERE bucket_id=%s", (peer,))
        assert list(candidates().values()) == ['shared_policy'] * 16
        db.execute("UPDATE bucket_tiering SET state='active' WHERE bucket_id=%s", (peer,))
        key, oversized = db.execute("""SELECT o.object_key,r.source_id FROM objects o JOIN raw_ranges r
                                     ON r.stream_id=o.stream_id WHERE o.bucket_id=%s ORDER BY r.source_id LIMIT 1""",
                                    (source.bucket_id,)).fetchone()
        with db.transaction():
            add_owners(db, source, 65, 1023, key)
        assert candidates()[str(oversized)] == 'eligible'
        with db.transaction():
            add_owners(db, source, 1024, 1024, key)
        rows = candidates()
        assert rows.pop(str(oversized)) == 'references_unconfirmed' and list(rows.values()) == ['eligible'] * 15
        db.execute("UPDATE tier_scans SET next_scan=0 WHERE bucket_id=%s", (source.bucket_id,))

        def moved():
            rows = {r['id']: r for r in source.api(route + '/usage?unit=raw')}
            held = rows.pop(str(oversized))
            return (held['phase'] is None and held['cold_bytes'] == 0 and len(rows) == 15
                    and all(r['cold_bytes'] > 0 and r['phase'] in (None, 'retiring') for r in rows.values()))

        wait_for(moved, 'scheduler did not isolate the oversized unit from its 15 neighbors')
    print('PASS 16 units x 65 owners eligible, one 1025-owner unit held while all 15 neighbors moved')


if __name__ == '__main__':
    main()
