"""File drop area. Layout (same for a folder or an S3 bucket):

    inbox/<member>/<customer>/<file>.csv     <- big files    -> FILE lane -> one Fargate task per lane
    api/<member>/<customer>/<push>.csv       <- small pushes -> API lane  -> always-on API worker service
    work/<member>/<customer>/<stamp>_<file>   <- dispatcher moves them here when it creates the job
"""
import io
import os
import shutil
import time
from . import config


PREFIXES = {"inbox": "FILE", "api": "API"}


def _parse(rel):
    """inbox|api / member / customer / file.csv  ->  (lane_type, member, customer, name)"""
    parts = rel.replace("\\", "/").split("/")
    if len(parts) != 4 or parts[0] not in PREFIXES or not parts[-1].lower().endswith(".csv"):
        return None
    return PREFIXES[parts[0]], parts[1], parts[2], parts[3]


class LocalStorage:
    def __init__(self, root=None):
        self.root = os.path.abspath(root or config.LOCAL_ROOT)
        for prefix in PREFIXES:
            os.makedirs(os.path.join(self.root, prefix), exist_ok=True)

    def list_inbox(self):
        out = []
        for prefix in PREFIXES:
            for dirpath, _, files in os.walk(os.path.join(self.root, prefix)):
                for f in files:
                    rel = os.path.relpath(os.path.join(dirpath, f), self.root).replace("\\", "/")
                    p = _parse(rel)
                    if p:
                        out.append((rel, *p))
        return sorted(out, key=lambda x: x[0])

    def claim(self, key, member, customer, name):
        new = f"work/{member}/{customer}/{time.time_ns()}_{name}"
        os.makedirs(os.path.dirname(os.path.join(self.root, new)), exist_ok=True)
        shutil.move(os.path.join(self.root, key), os.path.join(self.root, new))
        return new

    def open_text(self, key):
        return open(os.path.join(self.root, key), newline="", encoding="utf-8")

    def exists(self, key):
        return os.path.exists(os.path.join(self.root, key))


class S3Storage:
    def __init__(self, bucket=None):
        import boto3
        self.bucket = bucket or config.S3_BUCKET
        self.s3 = boto3.client("s3")

    def list_inbox(self):
        out = []
        pager = self.s3.get_paginator("list_objects_v2")
        for prefix in PREFIXES:
            for page in pager.paginate(Bucket=self.bucket, Prefix=prefix + "/"):
                for o in page.get("Contents", []):
                    p = _parse(o["Key"])
                    if p:
                        out.append((o["Key"], *p))
        return sorted(out, key=lambda x: x[0])

    def claim(self, key, member, customer, name):
        new = f"work/{member}/{customer}/{time.time_ns()}_{name}"
        self.s3.copy_object(Bucket=self.bucket, Key=new, CopySource={"Bucket": self.bucket, "Key": key})
        self.s3.delete_object(Bucket=self.bucket, Key=key)
        return new

    def open_text(self, key):
        body = self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read()
        return io.StringIO(body.decode("utf-8-sig"), newline="")

    def exists(self, key):
        try:
            self.s3.head_object(Bucket=self.bucket, Key=key)
            return True
        except self.s3.exceptions.ClientError:
            return False


def get_storage():
    return S3Storage() if config.STORAGE == "s3" else LocalStorage()
