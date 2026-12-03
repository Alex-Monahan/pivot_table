"""Make duckdb_capi/ hold the V2 C API headers of the DuckDB version the extension is built for.

The extension uses the V2 C API, which is unstable in DuckDB 2.x, so a binary only loads in the exact DuckDB version
whose headers it was compiled with. The headers of the default target version are committed to duckdb_capi/, and
duckdb_capi/DUCKDB_VERSION names that version. When the build targets another version (in CI, the DuckDB version being
built, for example when the community extensions repository rebuilds every extension for a new DuckDB release),
this downloads that version's headers first.

Usage: python sync_duckdb_v2_headers.py <target DuckDB version, such as v2.0.1>
"""

import pathlib
import sys
import urllib.request

HEADERS = ['duckdb_v2.h', 'duckdb_extension_v2.h']


def main():
    target = sys.argv[1]
    capi_dir = pathlib.Path(__file__).resolve().parent.parent / 'duckdb_capi'
    version_file = capi_dir / 'DUCKDB_VERSION'
    current = version_file.read_text().strip() if version_file.exists() else ''
    if current == target:
        print('duckdb_capi/ already holds the V2 headers of DuckDB %s' % target)
        return
    for header in HEADERS:
        url = 'https://raw.githubusercontent.com/duckdb/duckdb/%s/src/include/%s' % (target, header)
        print('Downloading %s' % url)
        with urllib.request.urlopen(url, timeout=60) as response:
            content = response.read()
        (capi_dir / header).write_bytes(content)
    version_file.write_text(target + '\n')
    print('duckdb_capi/ now holds the V2 headers of DuckDB %s (was %s)' % (target, current or 'unknown'))


if __name__ == '__main__':
    main()
