import base64
import json
from pathlib import Path
import subprocess
from typing import Any, Optional

from backend.app.storage.base import BaseStorageTier, StorageTier


class ArchiveMinioStorage(BaseStorageTier):
    tier_name: str = StorageTier.ARCHIVE.value
    CONTAINER_NAME: str = "tiering_minio_archive"
    ARCHIVE_DIR: str = "/data/archive-data"

    def __init__(self, fallback_dir: str = "data/archive-data") -> None:
        self.fallback_path = Path(fallback_dir)
        self.fallback_path.mkdir(parents=True, exist_ok=True)
        self._ensure_container_dir()

    def _file_path(self, data_id: str) -> str:
        safe_id = Path(data_id).name
        return f"{self.ARCHIVE_DIR}/{safe_id}.json"

    def _run_docker(self, shell_cmd: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            ["docker", "exec", self.CONTAINER_NAME, "sh", "-c", shell_cmd],
            capture_output=True,
            text=True,
            check=False,
        )

    def _ensure_container_dir(self) -> None:
        self._run_docker(f"mkdir -p {self.ARCHIVE_DIR}")

    def _fallback_file(self, data_id: str) -> Path:
        safe_id = Path(data_id).name
        return self.fallback_path / f"{safe_id}.json"

    def put(self, data_id: str, payload: Any) -> bool:
        serialized = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        encoded = base64.b64encode(serialized).decode("ascii")
        target = self._file_path(data_id)

        res = self._run_docker(f"echo '{encoded}' | base64 -d > '{target}'")
        if res.returncode == 0:
            return True

        try:
            self._fallback_file(data_id).write_bytes(serialized)
            return True
        except OSError:
            return False

    def get(self, data_id: str) -> Optional[Any]:
        target = self._file_path(data_id)
        res = self._run_docker(f"cat '{target}'")
        if res.returncode == 0 and res.stdout:
            try:
                return json.loads(res.stdout)
            except json.JSONDecodeError:
                return res.stdout

        fb = self._fallback_file(data_id)
        if fb.exists():
            return json.loads(fb.read_text(encoding="utf-8"))
        return None

    def delete(self, data_id: str) -> bool:
        target = self._file_path(data_id)
        res = self._run_docker(f"rm -f '{target}'")
        fb = self._fallback_file(data_id)
        fb_deleted = False
        if fb.exists():
            fb.unlink()
            fb_deleted = True
        return res.returncode == 0 or fb_deleted

    def exists(self, data_id: str) -> bool:
        target = self._file_path(data_id)
        res = self._run_docker(f"[ -f '{target}' ] && echo 'yes' || echo 'no'")
        if res.returncode == 0 and res.stdout.strip() == "yes":
            return True
        return self._fallback_file(data_id).exists()

    def get_usage_mb(self) -> float:
        res = self._run_docker(f"find '{self.ARCHIVE_DIR}' -type f -exec stat -c '%s' {{}} + 2>/dev/null || true")
        total_bytes = 0
        if res.returncode == 0 and res.stdout.strip():
            for line in res.stdout.strip().splitlines():
                if line.strip().isdigit():
                    total_bytes += int(line.strip())
        else:
            for f in self.fallback_path.glob("*.json"):
                if f.is_file():
                    total_bytes += f.stat().st_size
        return round(total_bytes / (1024 * 1024), 4)