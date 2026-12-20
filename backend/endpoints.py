from datetime import datetime, timezone
from pathlib import Path

from flask import Blueprint, abort, current_app, jsonify, request, send_from_directory

from backend.file_index import IndexUnavailable, TooManyImages, extract_timestamp_and_score
from config import day_folder

endpoints = Blueprint("endpoints", __name__)


def parse_isoformat_z(dt_str: str) -> datetime:
    if dt_str.endswith("Z"):
        dt_str = dt_str.replace("Z", "+00:00")
    return datetime.fromisoformat(dt_str).astimezone(timezone.utc)


@endpoints.route("/api/<datatype>/list", methods=["GET"])
def list_files(datatype):
    index = current_app.extensions["image_indexes"].get(datatype)
    if index is None:
        abort(404, f"Unknown data type '{datatype}'")

    start_str = request.args.get("start")
    end_str = request.args.get("end")
    if not start_str or not end_str:
        abort(400, "'start' and 'end' query parameters are required (ISO format)")

    try:
        start_dt = parse_isoformat_z(start_str)
        end_dt = parse_isoformat_z(end_str)
    except (ValueError, OverflowError):
        abort(400, "Invalid ISO datetime format")

    limit = current_app.config["MAX_LIST_RESULTS"]
    try:
        records = index.between(start_dt, end_dt, limit=limit)
    except TooManyImages:
        abort(400, f"Request a shorter interval with at most {limit} images")
    except IndexUnavailable:
        abort(503, "Image directory is temporarily unavailable; retry shortly")

    results = []
    for record in records:
        item = {
            "timestamp": record.timestamp.isoformat(),
            "url": f"/{datatype}/{record.filename}",
        }
        if record.rain_score is not None:
            item["rain_score"] = record.rain_score
        results.append(item)
    return jsonify(results)


@endpoints.route("/<datatype>/<filename>")
@endpoints.route("/api/<datatype>/<filename>")
def serve_file(datatype, filename):
    directory = current_app.config["IMG_DIRS"].get(datatype)
    if not directory:
        abort(404, f"Unknown data type '{datatype}'")
    if (filename.startswith(".") or not filename.lower().endswith(".png")
            or "\x00" in filename or len(filename.encode()) > 255):
        abort(404)
    try:
        timestamp, _ = extract_timestamp_and_score(filename)
    except ValueError:
        abort(404)
    # Keep URLs stable even if a legacy file moves into a dated folder.
    dated = day_folder(timestamp) / filename
    root = Path(directory).absolute()
    for relative in (dated, Path(filename)):
        candidate = root / relative
        try:
            if candidate.resolve(strict=True) == candidate and candidate.is_file():
                return send_from_directory(root, str(relative), mimetype="image/png")
        except (OSError, RuntimeError):
            continue
    abort(404)
