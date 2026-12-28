"""One-time drain for standalone jobs queued before workflow API integration."""

import os
import stat
import subprocess

import psycopg
from psycopg.rows import dict_row

from legacy_paths import THUMBNAIL_DIR, UPLOAD_DIR


def generate_thumbnail(upload_id: str):
    input_path = UPLOAD_DIR / upload_id
    if not stat.S_ISREG(input_path.lstat().st_mode):
        raise FileNotFoundError("Upload not found")
    THUMBNAIL_DIR.mkdir(parents=True, exist_ok=True)
    output_path = THUMBNAIL_DIR / f"{upload_id}.jpg"
    if output_path.exists():
        raise FileExistsError("Thumbnail already exists")
    subprocess.run(
        ["ffmpeg", "-nostdin", "-n", "-ss", "1", "-i", str(input_path), "-frames:v", "1", "-update", "1", str(output_path)],
        check=True, capture_output=True, text=True, timeout=30,
    )
    return output_path


def claim_next_job():
    with psycopg.connect(os.environ["DATABASE_URL"], row_factory=dict_row) as conn:
        row = conn.execute("""
            SELECT job_id, upload_id FROM jobs WHERE status = 'queued' AND operation = 'thumbnail'
            ORDER BY created_at, job_id LIMIT 1 FOR UPDATE SKIP LOCKED
        """).fetchone()
        if row is not None:
            conn.execute("UPDATE jobs SET status = 'running' WHERE job_id = %s", (row["job_id"],))
        return row


def finish_job(job_id, status, error=None):
    with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
        conn.execute("UPDATE jobs SET status = %s, error = %s WHERE job_id = %s AND status = 'running'",
                     (status, error, job_id))


def process_one_job():
    job = claim_next_job()
    if job is None:
        return None
    job_id = job["job_id"]
    try:
        output = generate_thumbnail(job["upload_id"].hex)
        if not output.is_file() or output.stat().st_size == 0:
            raise OSError("FFmpeg did not produce a thumbnail")
    except (OSError, subprocess.SubprocessError) as exc:
        print(f"Historical job {job_id} failed with {type(exc).__name__}: {exc}")
        if isinstance(exc, subprocess.CalledProcessError):
            print(exc.stderr)
        finish_job(job_id, "failed", "Thumbnail generation failed")
    else:
        finish_job(job_id, "succeeded")
    return job_id


def main():
    while process_one_job() is not None:
        pass


if __name__ == "__main__":
    main()
