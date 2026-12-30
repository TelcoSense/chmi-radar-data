from ipaddress import ip_address, ip_network

from flask import Flask, abort, request
from flask_cors import CORS

cors = CORS()


def create_app(config=None):
    app = Flask(__name__)
    from backend.file_index import FileIndex
    from config import EXTERNAL_ROOTS, INTERVAL_MINUTES, check_mount, load_config, viewer_dirs

    settings = load_config()
    check_mount(settings)
    app.config.from_mapping(
        IMG_DIRS=viewer_dirs(settings),
        IMAGE_INDEX_REFRESH_SECONDS=30,
        MAX_LIST_RESULTS=10000,
        API_LISTEN=settings.get("api", "listen", fallback="127.0.0.1:5000"),
        ALLOWED_CLIENTS=settings.get("api", "allowed_clients", fallback="127.0.0.1"),
    )
    if config is not None:
        app.config.update(config)
    networks = tuple(ip_network(value) for value in app.config["ALLOWED_CLIENTS"].split())
    if not networks:
        raise ValueError("[api] allowed_clients must contain at least one address")
    app.config["TRUSTED_HOSTS"] = ["localhost"] + [
        address.rsplit(":", 1)[0] for address in app.config["API_LISTEN"].split()
    ]

    @app.before_request
    def check_client():
        # Direct Waitress connections only. Never authorize via forwarded headers.
        try:
            peer = ip_address(request.remote_addr)
        except ValueError:
            abort(403)
        if not any(peer in network for network in networks):
            abort(403)

    @app.after_request
    def secure_response(response):
        response.headers["X-Content-Type-Options"] = "nosniff"
        return response

    # Threads start lazily on requests, so importing an app before forking is safe.
    app.extensions["image_indexes"] = {
        datatype: FileIndex(directory, app.config["IMAGE_INDEX_REFRESH_SECONDS"],
                            external=datatype in EXTERNAL_ROOTS, interval=INTERVAL_MINUTES[datatype])
        for datatype, directory in app.config["IMG_DIRS"].items()
    }
    cors.init_app(
        app,
        methods=["GET", "HEAD"],
        origins=["http://127.0.0.1:3001"],
    )

    from backend.endpoints import endpoints

    app.register_blueprint(endpoints)
    return app
