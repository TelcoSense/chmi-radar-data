from waitress import serve

from backend import create_app

app = create_app()


def main():
    listen = app.config["API_LISTEN"]
    if not listen.strip():
        raise ValueError("[api] listen must contain at least one address")
    serve(
        app,
        listen=listen,
        max_request_header_size=16 * 1024,
        max_request_body_size=1024,
        channel_timeout=30,
        cleanup_interval=10,
        expose_tracebacks=False,
    )


if __name__ == "__main__":
    main()
