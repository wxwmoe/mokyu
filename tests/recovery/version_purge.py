"""Administrative purge releases history and delete markers in versioned buckets."""
from tests.storage.source_quarantine import Fixture


def check(marker_only):
    bucket = Fixture()
    bucket.grant('bucket.settings', 'object.write', 'object.delete', 'object.versions.list')
    client = bucket.client
    target = dict(Bucket=bucket.name, Key='history')
    if not marker_only:
        bucket.put('history', b'null version')
    client.put_bucket_versioning(Bucket=bucket.name, VersioningConfiguration={'Status': 'Enabled'})
    if not marker_only:
        for i in range(3):
            bucket.put('history', bytes([i]))
    client.delete_object(**target)
    versions = client.list_object_versions(Bucket=bucket.name)
    assert versions['DeleteMarkers'] and len(versions.get('Versions', [])) == (0 if marker_only else 4)
    bucket.api('/api/v1/account/reauth', dict(password=bucket.password), expected=204)
    path = '/api/v1/buckets/' + bucket.bucket_id + '/purge'
    preview = bucket.api(path + '/preview', {})
    task = bucket.api(path, dict(confirm_name=bucket.name, confirmation=preview['confirmation']))
    bucket.finished(task, seconds=180)
    assert all(row['id'] != bucket.bucket_id for row in bucket.cli('bucket', 'list'))
    print('PASS purged', 'delete markers only' if marker_only else 'null and historical versions plus a delete marker', flush=True)


if __name__ == '__main__':
    check(False)
    check(True)
