"""Pushes a small batch of new source data for one scheduled lakehouse run.

Each run:
  - MySQL: inserts 3 new employees and gives 2 existing employees a raise
  - S3 source bucket: writes a new customers_<timestamp>.csv with 5 customers (DataSync copies it)
  - returns 5 Kafka messages (3 updates to existing employees, 2 new ones) for the MSK producer
"""

import csv
import io
import json
import os
import random
from datetime import date, datetime, timedelta, timezone

import boto3
import pymysql

SOURCE_BUCKET = os.environ["SOURCE_BUCKET"]
DB_HOST = os.environ["DB_HOST"]
DB_NAME = os.environ["DB_NAME"]
DB_SECRET_ARN = os.environ["DB_SECRET_ARN"]

FIRST_NAMES = ["Ava", "Liam", "Noah", "Emma", "Mia", "Ethan", "Zoe", "Omar", "Priya", "Lucas", "Chen", "Sofia"]
LAST_NAMES = ["Brown", "Wilson", "Nguyen", "Khan", "Lopez", "Clark", "Patel", "Young", "Kim", "Silva"]
DEPARTMENTS = ["engineering", "marketing", "finance", "sales", "operations"]
STATES = ["CA", "NY", "TX", "FL", "WA", "IL", "OH", "GA"]
CUSTOMER_HEADER = [
    "customer_id", "last_name", "first_name", "date_of_birth", "email", "creation_date",
    "phone", "address_state", "customer_status", "annual_income",
]

s3 = boto3.client("s3")
secrets = boto3.client("secretsmanager")


def random_name():
    return random.choice(FIRST_NAMES), random.choice(LAST_NAMES)


def run_index():
    #how many scheduled runs already wrote a customers file; keeps generated ids unique
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=SOURCE_BUCKET, Prefix="flatfiles/customers_")
    return sum(page.get("KeyCount", 0) for page in pages)


def push_mysql():
    secret = json.loads(secrets.get_secret_value(SecretId=DB_SECRET_ARN)["SecretString"])
    #TLS without CA verification: traffic stays inside the VPC
    conn = pymysql.connect(
        host=DB_HOST,
        user=secret["username"],
        password=secret["password"],
        database=DB_NAME,
        connect_timeout=10,
        ssl={"check_hostname": False},
    )
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT COALESCE(MAX(employee_id), 0) FROM employees")
            next_id = cur.fetchone()[0] + 1

            new_rows = []
            for offset in range(3):
                first, last = random_name()
                new_rows.append((next_id + offset, f"{first} {last}", random.choice(DEPARTMENTS), random.randint(45, 120) * 1000))
            cur.executemany(
                "INSERT INTO employees (employee_id, employee_name, department, salary) VALUES (%s, %s, %s, %s)",
                new_rows,
            )

            #2 raises for existing employees
            cur.execute("UPDATE employees SET salary = ROUND(salary * 1.03, 2) WHERE employee_id < %s ORDER BY RAND() LIMIT 2", (next_id,))
            updated = cur.rowcount

            #3 existing employees to send through Kafka as changes
            #(the sample data has NULL salaries on purpose, for the data-quality checks)
            cur.execute(
                "SELECT employee_id, employee_name, department, salary FROM employees "
                "WHERE salary IS NOT NULL ORDER BY RAND() LIMIT 3"
            )
            existing = cur.fetchall()
        conn.commit()
    finally:
        conn.close()
    return len(new_rows), updated, existing


def kafka_messages(index, existing):
    messages = [
        {
            "employee_id": emp_id,
            "employee_name": name,
            "department": random.choice(DEPARTMENTS),
            "salary": float(salary) + 2000,
        }
        for emp_id, name, _, salary in existing
    ]
    #new hires that only exist in Kafka, in their own id range
    for offset in range(2):
        first, last = random_name()
        messages.append({
            "employee_id": 5000 + index * 2 + offset,
            "employee_name": f"{first} {last}",
            "department": random.choice(DEPARTMENTS),
            "salary": float(random.randint(45, 120) * 1000),
        })
    return messages


def push_customers(index, now):
    buffer = io.StringIO()
    writer = csv.writer(buffer)
    writer.writerow(CUSTOMER_HEADER)
    for offset in range(5):
        first, last = random_name()
        birth = date(1960, 1, 1) + timedelta(days=random.randint(0, 15000))
        writer.writerow([
            1000 + index * 5 + offset,
            last,
            first,
            birth.isoformat(),
            f"{first.lower()}.{last.lower()}{index}{offset}@example.com",
            now.date().isoformat(),
            f"555-{random.randint(1000, 9999)}",
            random.choice(STATES),
            random.choice(["active", "active", "inactive"]),
            random.randint(40, 180) * 1000,
        ])

    key = f"flatfiles/customers_{now:%Y%m%dT%H%M%S}.csv"
    s3.put_object(Bucket=SOURCE_BUCKET, Key=key, Body=buffer.getvalue().encode("utf-8"))
    return key


def handler(event, context):
    now = datetime.now(timezone.utc)
    index = run_index()

    inserted, updated, existing = push_mysql()
    customers_key = push_customers(index, now)
    messages = kafka_messages(index, existing)

    result = {
        "run_index": index,
        "mysql": {"inserted": inserted, "updated": updated},
        "customers_file": customers_key,
        "messages": messages,
    }
    print(json.dumps(result))
    return result
