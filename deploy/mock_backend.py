"""Mock backend service for integration testing."""
import json
import os
import time
from flask import Flask, request, jsonify

app = Flask(__name__)
SERVICE_ID = os.environ.get("SERVICE_ID", "mock-backend")
call_log = []


@app.route("/", defaults={"path": ""}, methods=["GET", "POST", "PUT", "DELETE"])
@app.route("/<path:path>", methods=["GET", "POST", "PUT", "DELETE"])
def handle_request(path):
    txn_id = request.headers.get("X-Transaction-ID", "unknown")
    forwarded_by = request.headers.get("X-Forwarded-By", "unknown")

    entry = {
        "service_id": SERVICE_ID,
        "transaction_id": txn_id,
        "forwarded_by": forwarded_by,
        "method": request.method,
        "path": f"/{path}",
        "timestamp": time.time_ns(),
    }
    call_log.append(entry)

    return jsonify({
        "service_id": SERVICE_ID,
        "transaction_id": txn_id,
        "status": "processed",
        "path": f"/{path}",
        "timestamp_ns": time.time_ns(),
    })


@app.route("/_calls", methods=["GET"])
def get_calls():
    return jsonify({"calls": call_log})


@app.route("/_reset", methods=["POST"])
def reset_calls():
    call_log.clear()
    return jsonify({"status": "reset"})


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8080"))
    app.run(host="0.0.0.0", port=port)
