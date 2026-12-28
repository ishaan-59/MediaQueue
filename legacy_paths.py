"""Filesystem locations used by historical uploads and standalone thumbnail jobs."""

from pathlib import Path


DATA_DIR = Path(__file__).resolve().parent / "data"
UPLOAD_DIR = DATA_DIR / "uploads"
THUMBNAIL_DIR = DATA_DIR / "thumbnails"
