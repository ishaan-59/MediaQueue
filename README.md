# MediaQueue

MediaQueue is a video-processing API built with FastAPI and FFmpeg. Upload a video, queue a background job in PostgreSQL, and retrieve a JPEG thumbnail generated at the one-second mark. A separate Python worker processes jobs so the API can return a job ID immediately.

## Requirements

- Python 3.12, the version used for development
- FFmpeg on your `PATH`. Run `ffmpeg -version` to check.
- Docker with its engine running for the PostgreSQL job queue

## Set up Python

From the repository root on macOS or Linux, run:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

## Run a background thumbnail job

### Start PostgreSQL

For a fresh setup, create the local PostgreSQL container. Replace `your_local_password` here and in `DATABASE_URL` below with the same local development password. Use letters and numbers for this example so the password can go directly in the URL.

```bash
docker run -d \
  --name mediaqueue-learning-db \
  -e POSTGRES_USER=mediaqueue \
  -e POSTGRES_PASSWORD=your_local_password \
  -e POSTGRES_DB=mediaqueue \
  -p 127.0.0.1:55433:5432 \
  -v mediaqueue-learning-pgdata:/var/lib/postgresql/data \
  postgres:17
```

If you already created the container, use `docker start mediaqueue-learning-db` when it is stopped. The named volume keeps the database files between sessions.

Check readiness before running the migration:

```bash
docker exec mediaqueue-learning-db pg_isready -h 127.0.0.1 -U mediaqueue -d mediaqueue
```

When PostgreSQL reports `accepting connections`, apply the migration once per fresh database from the repository root:

```bash
docker exec -i mediaqueue-learning-db psql -v ON_ERROR_STOP=1 \
  -U mediaqueue -d mediaqueue < db/001_create_jobs.sql
```

### Start the API and worker

In the first terminal, from the repository root, start the API:

```bash
source .venv/bin/activate
export DATABASE_URL='postgresql://mediaqueue:your_local_password@127.0.0.1:55433/mediaqueue'
python -m uvicorn main:app --reload
```

In a second terminal, from the same folder, activate `.venv` and export the same `DATABASE_URL` again. Then start the worker:

```bash
python -m worker
```

The worker checks for queued jobs every two seconds when idle. Leave both processes running while you try the workflow.

### Upload, queue, and view the result

1. Open [the interactive API documentation](http://127.0.0.1:8000/docs). Use **POST `/uploads`** to upload a video longer than one second. Copy its `upload_id`.
2. Use **POST `/jobs`** with a JSON body containing that upload ID:

   ```json
   {"upload_id": "YOUR-UPLOAD-ID"}
   ```

   The API responds with `202 Accepted`, a `job_id`, and status `queued`.
3. Use **GET `/jobs/{job_id}`** to check the job. A job moves from `queued` to `running`, then to `succeeded` or `failed`. Refresh or request the status again if the worker is still processing it.
4. When the job succeeds, open `http://127.0.0.1:8000/uploads/<upload_id>/thumbnail` in your browser. Use the **upload ID** for this URL and the **job ID** for the status URL. For UUID path fields in the interactive docs, use the hyphenated `8-4-4-4-12` form.

## Generate a thumbnail directly

The direct workflow uses the API and FFmpeg. With your virtual environment active, run `python -m uvicorn main:app --reload`. Upload a fresh video in `/docs` and call **POST `/uploads/{upload_id}/thumbnail`**. The request waits for FFmpeg and returns the JPEG filename. Use **GET `/uploads/{upload_id}/thumbnail`** to view the image.

Uploads are stored under generated IDs in `data/uploads`. Thumbnails are saved in `data/thumbnails`. Each upload has one thumbnail filename. Repeating the direct generation request returns `409 Conflict`, and retrieving a missing thumbnail returns `404 Not Found`.

## API reference

| Method | Path | Result |
|---|---|---|
| `GET` | `/health` | Check that the API is running |
| `POST` | `/uploads` | Store an uploaded file and return its upload ID |
| `POST` | `/jobs` | Queue a thumbnail job and return its job ID |
| `GET` | `/jobs/{job_id}` | Return the saved job status and any error |
| `POST` | `/uploads/{upload_id}/thumbnail` | Generate a JPEG during the request |
| `GET` | `/uploads/{upload_id}/thumbnail` | Retrieve the JPEG |

## Run the tests

With the virtual environment active, run:

```bash
python -m pip install -r requirements-dev.txt
python -m pytest -q
```

The automated tests generate a sample video with FFmpeg and use temporary storage. They cover the direct upload-to-thumbnail workflow, duplicate generation, and missing thumbnails. For a manual check of the worker's failure path, upload a text file and queue it as above. The job should reach `failed`, and the worker terminal should show the FFmpeg error.

## Roadmap

1. Run the queued thumbnail workflow on a Jetson Orin Nano.
2. Add video compression, worker retries and recovery, and a web interface.
3. Add trimming, cropping, resizing, and audio controls.
4. Add transcription, editable captions, and subtitle export.
5. Explore pause removal, transcript-based editing, and suggested highlights.
