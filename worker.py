import os
import psycopg
import subprocess
import time

from psycopg.rows import dict_row
from main import generate_thumbnail

def claim_next_job():
    query =  """
    SELECT job_id, upload_id
    FROM jobs
    WHERE status = 'queued'
    ORDER BY created_at, job_id
    LIMIT 1
    FOR UPDATE SKIP LOCKED
    """
    
    with psycopg.connect(os.environ["DATABASE_URL"], row_factory=dict_row) as conn:
        row = conn.execute(query).fetchone()

        if row == None:
            return None
    
        conn.execute("UPDATE jobs SET status = 'running' WHERE job_id = %s", (row["job_id"],))
    return row

def finish_job(job_id, status, error=None):
    query = """
    UPDATE jobs
    SET status = %s, error = %s
    WHERE job_id = %s"""

    with psycopg.connect(os.environ["DATABASE_URL"], row_factory=dict_row) as conn:
        
        conn.execute(query, (status, error, job_id))

def process_one_job():
    job = claim_next_job()

    if not job:
        return None

    job_id = job["job_id"]

    upload_id = job["upload_id"]

    try:
        output_path = generate_thumbnail(upload_id.hex)

        if not output_path.is_file() or output_path.stat().st_size == 0:
            raise OSError("FFmpeg did not produce a thumbnail")
    
    except (OSError, subprocess.SubprocessError) as exc:
        print(f"Job {job_id} failed with {type(exc).__name__}: {exc}")
        if isinstance(exc, subprocess.CalledProcessError):
            print(exc.stderr)
        finish_job(job_id, "failed", "Thumbnail generation failed")
        
    else:
        finish_job(job_id, "succeeded")

    return job_id

def main():
    while True:
        job_id = process_one_job()
        if not job_id:
            time.sleep(2)

if __name__ == "__main__":
    main()