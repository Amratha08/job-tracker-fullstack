import os
import json
from flask import Flask, request, jsonify

app = Flask(__name__)

LANDING_DIR = "./landing_data"
os.makedirs(LANDING_DIR, exist_ok=True)

@app.route('/health', methods=['GET'])
def health_check():
    return jsonify({"status": "UP", "service": "workforce-ingestion-api"}), 200

@app.route('/ingest', methods=['POST'])
def ingest_record():
    data = request.get_json()

    if not data or 'employee_id' not in data or 'email' not in data:
        return jsonify({
            "status": "Failed",
            "message": "Missing required fields: 'employee_id' and 'email' are mandatory."
        }), 400

    file_name = f"employee_{data['employee_id']}.json"
    file_path = os.path.join(LANDING_DIR, file_name)

    # Write as single-line JSON string (PySpark NDJSON compatible)
    with open(file_path, 'w') as f:
        json.dump(data, f)

    return jsonify({
        "status": "Success",
        "message": f"Record for employee {data['employee_id']} ingested successfully.",
        "landing_file": file_path
    }), 201

if __name__ == '__main__':
    print(f"Starting Ingestion API... Landing directory: {os.path.abspath(LANDING_DIR)}")
    app.run(host='0.0.0.0', port=5000, debug=True)