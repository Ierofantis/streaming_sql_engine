"""
Start the app:  python -m streaming_sql_engine.app
"""

import argparse
import socket
import threading
import webbrowser


def _free_port(preferred: int) -> int:
    for port in [preferred] + list(range(preferred + 1, preferred + 20)):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
            try:
                probe.bind(("127.0.0.1", port))
                return port
            except OSError:
                continue
    raise SystemExit(f"No free port between {preferred} and {preferred + 19}. Pass --port.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Compare two large files with the streaming SQL engine.")
    parser.add_argument("--port", type=int, default=8765, help="port to listen on (default 8765)")
    parser.add_argument("--no-browser", action="store_true", help="do not open the browser")
    args = parser.parse_args()

    try:
        import uvicorn
        from .server import app
    except ImportError as exc:
        raise SystemExit(
            f"The app needs extra packages ({exc.name} is missing). "
            "Install them with: pip install fastapi uvicorn psutil openpyxl"
        )

    port = _free_port(args.port)
    url = f"http://127.0.0.1:{port}"
    print(f"The streaming SQL engine app is running at {url}  (Ctrl+C to stop)")
    if not args.no_browser:
        threading.Timer(0.8, webbrowser.open, args=(url,)).start()
    uvicorn.run(app, host="127.0.0.1", port=port, log_level="warning")


if __name__ == "__main__":
    main()
