"""Output files laid out as <root>/<campaign>/job-<n>/<name>, written via temp file and rename."""

import hashlib

from fsspec.core import url_to_fs

_CHUNK = 1 << 20


class Storage:
    def __init__(self, root: str):
        # url_to_fs picks the filesystem from the scheme; gs:// needs the optional gcsfs.
        # For gs:// roots the returned paths lose the scheme; this version uses local folders only.
        self.fs, self.root = url_to_fs(root)
        self.root = self.root.rstrip("/")

    def job_dir(self, campaign: str, job: int) -> str:
        return f"{self.root}/{campaign}/job-{job}"

    def ensure_job_dir(self, campaign: str, job: int) -> str:
        """Create the job folder if needed and return its path."""
        d = self.job_dir(campaign, job)
        self.fs.makedirs(d, exist_ok=True)
        return d

    def path(self, campaign: str, job: int, name: str) -> str:
        return f"{self.job_dir(campaign, job)}/{name}"

    def tmp_path(self, final: str, attempt: int) -> str:
        """Per-attempt temp name, so a leftover attempt cannot overwrite a newer one."""
        return f"{final}.part{attempt}"

    def commit(self, tmp: str, final: str) -> None:
        if not self.fs.exists(tmp):
            raise FileNotFoundError(f"cannot commit {final}: {tmp} does not exist")
        self.fs.mv(tmp, final)

    def exists(self, path: str) -> bool:
        return self.fs.exists(path)

    def checksum(self, path: str) -> str:
        h = hashlib.sha256()
        with self.fs.open(path, "rb") as f:
            while chunk := f.read(_CHUNK):
                h.update(chunk)
        return h.hexdigest()

    def size(self, path: str) -> int:
        return self.fs.size(path)
