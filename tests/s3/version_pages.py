"""Version cursors survive removal and replacement; directory boundaries use key order."""
from botocore.exceptions import ClientError

from tests.storage.source_quarantine import Fixture


def run():
    bucket = Fixture()
    bucket.grant('bucket.list', 'bucket.settings', 'object.write', 'object.delete',
                 'object.versions.list', 'object.versions.delete')
    client = bucket.client
    name = bucket.name

    def mode(value):
        client.put_bucket_versioning(Bucket=name, VersioningConfiguration={'Status': value})

    def page(key, marker=None, **options):
        if marker:
            options['KeyMarker'] = marker['NextKeyMarker']
            if 'NextVersionIdMarker' in marker:
                options['VersionIdMarker'] = marker['NextVersionIdMarker']
        return client.list_object_versions(Bucket=name, Prefix=key, MaxKeys=1, **options)

    bucket.put('off/a/photo', b'folder')
    bucket.put('off/a0', b'next')
    first = page('off/', Delimiter='/')
    assert first['CommonPrefixes'] == [dict(Prefix='off/a/')]
    assert page('off/', first, Delimiter='/')['Versions'][0]['Key'] == 'off/a0'

    key = 'history/a'
    bucket.put(key, b'baseline')
    mode('Enabled')
    for n in range(64):
        bucket.put(f'current/a/{n:02}', b'a')
    for name_key in ('current/b/0', 'current/b/1', 'current/c/0', 'current/e/0'):
        bucket.put(name_key, b'b')
    for name_key in ('current/b/0', 'current/c/0'):
        client.delete_object(Bucket=name, Key=name_key)
    for limit in (1, 2, 1000):
        options = dict(Bucket=name, Prefix='current/', Delimiter='/', MaxKeys=limit)
        visible = []
        while True:
            current = client.list_objects_v2(**options)
            visible.extend(row['Prefix'] for row in current.get('CommonPrefixes', []))
            if not current['IsTruncated']:
                break
            options['ContinuationToken'] = current['NextContinuationToken']
        assert visible == ['current/a/', 'current/b/', 'current/e/'], visible

    created = [bucket.put(key, bytes([i]))['VersionId'] for i in range(3)]
    deleted = client.delete_object(Bucket=name, Key=key)['VersionId']
    sibling = bucket.put('history/b', b'sibling')['VersionId']
    first = page('history/')
    # Existing object version IDs remain valid as explicit starting positions.
    manual = page('history/', KeyMarker=key, VersionIdMarker=created[1])
    assert manual['Versions'][0]['VersionId'] == created[0]
    seen = []
    result = first
    while True:
        row, = result.get('Versions', []) + result.get('DeleteMarkers', [])
        seen.append(row['VersionId'])
        client.delete_object(Bucket=name, Key=row['Key'], VersionId=row['VersionId'])
        if not result['IsTruncated']:
            break
        result = page('history/', result)
    assert seen == [deleted, *reversed(created), 'null', sibling], seen
    try:
        page('history/', KeyMarker=key, VersionIdMarker=created[0])
    except ClientError as error:
        assert error.response['Error']['Code'] == 'InvalidArgument', error.response
    else:
        raise AssertionError('a missing explicit version marker silently skipped older versions')

    key = 'suspended/a'
    original = bucket.put(key, b'numbered')['VersionId']
    mode('Suspended')
    bucket.put(key, b'first null')
    current = page('suspended/')
    assert current['Versions'][0]['VersionId'] == 'null' and current['IsTruncated']
    bucket.put(key, b'replaced null')
    assert page('suspended/', current)['Versions'][0]['VersionId'] == original

    mode('Enabled')
    folder = 'directory/album::'
    for i in range(18):
        bucket.put(folder + 'photo', bytes([i]))
    bucket.put(folder + 'other', b'in the same prefix')
    following = 'directory/album:;'
    bucket.put(following, b'first key after the prefix')
    first = page('directory/', Delimiter='::')
    assert first['CommonPrefixes'] == [dict(Prefix=folder)] and first['IsTruncated']
    after = page('directory/', first, Delimiter='::')
    assert after['Versions'][0]['Key'] == following and not after['IsTruncated']
    inside = page('directory/', KeyMarker=folder + 'anything', Delimiter='::')
    assert inside['Versions'][0]['Key'] == following
    print('PASS removed markers, replaced null version, explicit version ID and delimiter prefix boundaries')


if __name__ == '__main__':
    run()
