# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0
"""Bucket helpers: create it, measure a prefix, delete a prefix."""

from __future__ import annotations

import os
import sys

from pyarrow import fs


def filesystem() -> fs.S3FileSystem:
    return fs.S3FileSystem(
        access_key=os.environ["AWS_ACCESS_KEY_ID"],
        secret_key=os.environ["AWS_SECRET_ACCESS_KEY"],
        endpoint_override=os.environ["AWS_ENDPOINT"],
        region=os.environ["AWS_REGION"],
        allow_bucket_creation=True,
    )


def usage(prefix: str) -> dict[str, int]:
    """Objects and bytes under ``bucket/prefix``, including superseded files."""
    selector = fs.FileSelector(prefix, recursive=True, allow_not_found=True)
    files = [f for f in filesystem().get_file_info(selector) if f.is_file]
    return {"files": len(files), "bytes": sum(f.size for f in files)}


def delete(prefix: str) -> None:
    s3 = filesystem()
    if s3.get_file_info(prefix).type != fs.FileType.NotFound:
        s3.delete_dir(prefix)


if __name__ == "__main__":
    bucket = os.environ["AWS_BUCKET"]
    if sys.argv[1] == "mkbucket":
        filesystem().create_dir(bucket)
        print(f"bucket {bucket} ready")
    elif sys.argv[1] == "usage":
        print(usage(f"{bucket}/{sys.argv[2]}"))
