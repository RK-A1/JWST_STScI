"""
Read-only reader for the copied source DuckDB.

The original JWST project stored everything in DuckDB. This project copies that
file once into include/jwst_source.duckdb (a scaffold step) and treats it purely
as an immutable extract source — we never write to it. Everything downstream
lives in Postgres / Greenplum.

Why a copy and not a symlink? The Astro CLI only mounts dags/ plugins/ include/
tests/ into the Airflow container, and a symlink pointing *outside* that mount
root does not resolve inside the container. So the file must physically live
under include/.
"""

from pathlib import Path

import duckdb

# Below this Flickr photo_id the archive contains non-space images (logos,
# event photos, etc.). Verified: keeps 765 real space images out of ~4,345.
MIN_SPACE_PHOTO_ID = 52258025987

SOURCE_DB = Path(__file__).resolve().parent / "jwst_source.duckdb"


def fetch_space_photos() -> list[dict]:
    """Return the real-space-image rows from the source DuckDB.

    Filters out sub-threshold non-space photos and rewrites image_path to a
    container-correct path under include/images/ (the source stored a stale
    Docker path from the old project).
    """
    con = duckdb.connect(str(SOURCE_DB), read_only=True)
    try:
        rows = con.execute(
            """
            SELECT photo_id, title, description, tags, image_path, date_taken
            FROM photos
            WHERE TRY_CAST(photo_id AS BIGINT) >= ?
            ORDER BY TRY_CAST(photo_id AS BIGINT)
            """,
            [MIN_SPACE_PHOTO_ID],
        ).fetchall()
    finally:
        con.close()

    images_dir = Path(__file__).resolve().parent / "images"
    out: list[dict] = []
    for photo_id, title, description, tags, image_path, date_taken in rows:
        fname = Path(image_path).name if image_path else f"{photo_id}.jpg"
        out.append(
            {
                "photo_id": int(photo_id),
                "title": title,
                "description": description,
                "tags": list(tags) if tags is not None else [],
                "image_path": str(images_dir / fname),
                "date_taken": date_taken,
            }
        )
    return out
