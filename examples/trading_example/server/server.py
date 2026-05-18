import os
import sys

sys.path.append(os.path.join(os.path.dirname(__file__), "..", "..", ".."))

from nuncio.server import serve


def main() -> None:
    host = os.getenv("NUNCIO_SERVER_HOST", "0.0.0.0")
    port = int(os.getenv("NUNCIO_SERVER_PORT", "8080"))
    serve(host=host, port=port)


if __name__ == "__main__":
    main()

