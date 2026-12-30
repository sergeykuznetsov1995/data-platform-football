#!/usr/bin/env python3
"""Read-only Iceberg table readback verification against backed-up metadata JSON."""
import argparse
import json
import os
from pathlib import Path
import sys
import tempfile


def s3_properties():
    endpoint = os.environ.get('S3_ENDPOINT', 'seaweedfs:8333').strip()
    scheme = os.environ.get('S3_SCHEME', 'http').strip().lower()
    if scheme not in {'http', 'https'}:
        raise ValueError('invalid S3 scheme')
    if '://' not in endpoint:
        endpoint = f'{scheme}://{endpoint}'
    access = os.environ.get('S3_ACCESS_KEY', '')
    secret = os.environ.get('S3_SECRET_KEY', '')
    if not access or not secret:
        raise ValueError('S3 credentials required')
    return {
        's3.endpoint': endpoint.rstrip('/'),
        's3.region': os.environ.get('S3_REGION', 'us-east-1'),
        's3.access-key-id': access,
        's3.secret-access-key': secret,
        's3.path-style-access': 'true',
    }


def verify_metadata(
    metadata_text,
    expected_snapshot,
    table_name,
    props=None,
    static_table_cls=None,
    file_io_cls=None,
):
    if static_table_cls is None or file_io_cls is None:
        from pyiceberg.io.pyarrow import PyArrowFileIO
        from pyiceberg.table import StaticTable

        static_table_cls = static_table_cls or StaticTable
        file_io_cls = file_io_cls or PyArrowFileIO
    if props is None:
        props = s3_properties()

    parsed = json.loads(metadata_text)
    if parsed.get('current-snapshot-id') != expected_snapshot:
        raise ValueError('metadata current-snapshot-id mismatch')

    with tempfile.TemporaryDirectory() as temporary:
        meta_file = Path(temporary) / 'saved.metadata.json'
        meta_file.write_text(metadata_text, encoding='utf-8')
        table = static_table_cls.from_metadata(str(meta_file), properties=props)
        table.io = file_io_cls(props)
        current = table.current_snapshot()
        if current is None or current.snapshot_id != expected_snapshot:
            raise ValueError('loaded snapshot mismatch')
        fields = list(table.schema().fields)
        if not fields:
            raise ValueError('empty schema')
        arrow_table = table.scan(snapshot_id=expected_snapshot, limit=5).to_arrow()
        sample_rows = int(arrow_table.num_rows)
        if sample_rows <= 0:
            raise ValueError('zero rows read from snapshot')

    return {
        'ok': True,
        'table': table_name,
        'snapshot_id': int(expected_snapshot),
        'fields': len(fields),
        'sample_rows': sample_rows,
    }


def parse_args(argv):
    parser = argparse.ArgumentParser(description='Read-only StaticTable restore verification')
    parser.add_argument('--expected-snapshot', type=int, required=True)
    parser.add_argument('--table-name', required=True)
    return parser.parse_args(argv)


if __name__ == '__main__':
    try:
        args = parse_args(sys.argv[1:])
        raw = sys.stdin.read()
        if not raw.strip():
            raise ValueError('empty metadata JSON on stdin')
        result = verify_metadata(raw, args.expected_snapshot, args.table_name)
        print(json.dumps(result))
    except Exception:
        print('table readback verification failed (metadata, snapshot or S3 read)', file=sys.stderr)
        sys.exit(1)
