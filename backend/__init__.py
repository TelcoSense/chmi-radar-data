from flask import Flask
from flask_cors import CORS

cors = CORS()


def create_app(config=None):
    app = Flask(__name__)
    from backend.app_config import IMG_DIRS
    from backend.file_index import FileIndex

    app.config.from_mapping(IMG_DIRS=IMG_DIRS, IMAGE_INDEX_REFRESH_SECONDS=30)
    if config is not None:
        app.config.update(config)
    # Threads start lazily on requests, so importing an app before forking is safe.
    app.extensions["image_indexes"] = {
        datatype: FileIndex(directory, app.config["IMAGE_INDEX_REFRESH_SECONDS"])
        for datatype, directory in app.config["IMG_DIRS"].items()
    }
    cors.init_app(
        app,
        supports_credentials=True,
        origins=["http://127.0.0.1:3001"],
    )

    from backend.endpoints import endpoints

    app.register_blueprint(endpoints)
    return app
