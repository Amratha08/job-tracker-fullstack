import requests

url = "http://127.0.0.1:5000/ingest"

records = [
    {"employee_id": 1001, "name": "Melvita Louis", "email": "melvita@example.com", "department": "Engineering", "salary": 85000},
    {"employee_id": 1002, "name": "Jaison Louis", "email": "jaison@example.com", "department": "Engineering", "salary": 90000},
    {"employee_id": 1003, "name": "Wilson Louis", "email": "wilson@example.com", "department": "Finance", "salary": 95000}
]

for record in records:
    response = requests.post(url, json=record)
    print(f"Status Code: {response.status_code} | Response: {response.json()}")