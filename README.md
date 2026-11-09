# MediaQueue

MediaQueue is a local video-processing API built with FastAPI and FFmpeg. Upload a video, generate a JPEG thumbnail from the one-second mark, and retrieve the image through the API.

## Requirements

- Python 3.12, the version used for development
- FFmpeg available on your `PATH`. Run `ffmpeg -version` to check.

## Run locally

From the repository root, run these commands on macOS or Linux.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m uvicorn main:app --reload
```

Open [the interactive API documentation](http://127.0.0.1:8000/docs) in your browser.

## Generate your first thumbnail

1. In `/docs`, expand **POST `/uploads`** and click **Try it out**. Choose a video longer than one second, click **Execute**, and copy the `upload_id` from the response.
2. Expand **POST `/uploads/{upload_id}/thumbnail`**. Enter the upload ID in standard UUID format with hyphens (`8-4-4-4-12`) and click **Execute**. The response includes the generated JPEG filename.
3. To view the JPEG, open `http://127.0.0.1:8000/uploads/<upload_id>/thumbnail` in your browser, replacing `<upload_id>` with your ID.

| Method | Path | Result |
|---|---|---|
| `GET` | `/health` | Check that the API is running |
| `POST` | `/uploads` | Store an uploaded file and return its ID |
| `POST` | `/uploads/{upload_id}/thumbnail` | Generate a JPEG and return its filename |
| `GET` | `/uploads/{upload_id}/thumbnail` | Retrieve the JPEG |

Uploads are stored under generated IDs in `data/uploads`. Thumbnails are saved separately in `data/thumbnails`. A second generation request for the same upload returns `409 Conflict`. Retrieving a missing thumbnail returns `404 Not Found`.

## Run the tests

With the virtual environment active, run:

```bash
python -m pip install -r requirements-dev.txt
python -m pytest -q
```

The tests use temporary storage and generate their own sample video with FFmpeg. They cover the upload-to-thumbnail workflow, duplicate generation, and missing thumbnails. Uvicorn can be stopped while the tests run.

## Roadmap

The current version stores files locally and generates thumbnails during the HTTP request.

1. Add database-backed jobs, background workers, video compression, and a web interface.
2. Add trimming, cropping, resizing, and audio controls.
3. Add transcription, editable captions, and subtitle export.
4. Explore pause removal, transcript-based editing, and suggested highlights.ˇ