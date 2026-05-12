from http.server import BaseHTTPRequestHandler, HTTPServer
import subprocess


class ReloadHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        if self.path != "/reload":
            self.send_response(404)
            self.end_headers()
            return

        result = subprocess.run(
            ["nginx", "-s", "reload"],
            capture_output=True,
            text=True,
            check=False,
        )
        if result.returncode == 0:
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"reloaded\n")
            return

        self.send_response(500)
        self.end_headers()
        self.wfile.write((result.stderr or "reload failed").encode("utf-8"))

    def log_message(self, format, *args):
        return


if __name__ == "__main__":
    HTTPServer(("0.0.0.0", 9000), ReloadHandler).serve_forever()
