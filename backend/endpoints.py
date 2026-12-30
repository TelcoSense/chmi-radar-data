from datetime import datetime, timezone
from pathlib import Path

from flask import Blueprint, abort, current_app, jsonify, render_template, request, send_from_directory

from backend.file_index import IndexUnavailable, TooManyImages
from config import (
    EXTERNAL_ROOTS, PRODUCTS, TEMPERATURE_EDGES, TEMPERATURE_FILE, TEMPERATURE_GRID, day_folder, legend_bins,
)

endpoints = Blueprint("endpoints", __name__)


@endpoints.get("/")
def browser():
    external = [key for key in EXTERNAL_ROOTS if key in current_app.config["IMG_DIRS"]]
    legends = {product: legend_bins(product) for product in (*PRODUCTS, *external)}
    response = current_app.make_response(render_template(
        "browser.html", legends=legends, temperature_grid=TEMPERATURE_GRID,
        temperature_max=TEMPERATURE_EDGES[-1],
    ))
    response.headers["Content-Security-Policy"] = (
        "default-src 'self'; img-src 'self' https://tile.openstreetmap.org; "
        "object-src 'none'; base-uri 'none'; frame-ancestors 'none'"
    )
    return response


def image_index(datatype):
    index = current_app.extensions["image_indexes"].get(datatype)
    if index is None:
        abort(404, f"Unknown data type '{datatype}'")
    return index


@endpoints.errorhandler(IndexUnavailable)
def unavailable(error):
    return "Image directory is temporarily unavailable; retry shortly", 503


@endpoints.get("/api/<datatype>/availability")
def availability(datatype):
    index = image_index(datatype)
    return jsonify(expected=1440 // index.interval, days=index.availability())


@endpoints.get("/api/<datatype>/latest")
def latest_image(datatype):
    record = image_index(datatype).latest()
    if record is None:
        abort(404, "No images available")
    response = serve_file(datatype, record.filename)
    response.cache_control.no_cache = True
    return response


def parse_isoformat_z(dt_str: str) -> datetime:
    if dt_str.endswith("Z"):
        dt_str = dt_str.replace("Z", "+00:00")
    return datetime.fromisoformat(dt_str).astimezone(timezone.utc)


@endpoints.route("/api/<datatype>/list", methods=["GET"])
def list_files(datatype):
    index = image_index(datatype)

    start_str = request.args.get("start")
    end_str = request.args.get("end")
    if request.args.get("day") == "latest" and start_str is None and end_str is None:
        latest = index.latest()
        if latest is None:
            return jsonify([])
        end_dt = latest.timestamp
        start_dt = end_dt.replace(hour=0, minute=0, second=0, microsecond=0)
    else:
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

    include_path = request.args.get("include_path") == "1"
    results = []
    for record in records:
        item = {
            "timestamp": record.timestamp.isoformat(),
            "url": f"/{datatype}/{record.filename}",
        }
        if include_path:
            item["path"] = str(index.directory / (record.day or Path()) / record.filename)
        if record.score is not None:
            key = "median_temperature_c" if datatype in ("temperature", "tempcz", "tempref") else "rain_score"
            item[key] = record.score
        results.append(item)
    return jsonify(results)


@endpoints.route("/<datatype>/<filename>")
@endpoints.route("/api/<datatype>/<filename>")
def serve_file(datatype, filename):
    index = image_index(datatype)
    if (filename.startswith(".") or not filename.lower().endswith(".png")
            or "\x00" in filename or len(filename.encode()) > 255):
        abort(404)
    try:
        timestamp, _ = index.parse_name(filename)
    except ValueError:
        abort(404)
    # Keep URLs stable even if a legacy file moves into a dated folder.
    dated = day_folder(timestamp) / filename
    root = index.directory.absolute()
    candidates = [dated] if index.external else [dated, Path(filename)]
    # Keep bookmarked pre-score temperature URLs and cached index entries working.
    if datatype == "temperature" and filename == f"temperature_{timestamp:%Y%m%d%H%M%S}.png":
        folder = root / dated.parent
        try:
            if folder.resolve() == folder:
                candidates.extend(
                    path.relative_to(root) for path in folder.glob(f"{dated.stem}_*.png")
                    if TEMPERATURE_FILE.fullmatch(path.name)
                )
        except (OSError, RuntimeError):
            pass
    for relative in candidates:
        candidate = root / relative
        try:
            if candidate.resolve(strict=True) == candidate and candidate.is_file():
                return send_from_directory(root, str(relative), mimetype="image/png")
        except (OSError, RuntimeError):
            continue
    abort(404)
