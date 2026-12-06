"""Runs fakesnow with a table for the tests: prints its port and serves until stdin is closed."""

import sys

import fakesnow
import snowflake.connector

with fakesnow.server() as connection:
    with snowflake.connector.connect(**connection) as session:
        for statement in [
            "CREATE DATABASE LAKE",
            "CREATE SCHEMA LAKE.SALES",
            "CREATE TABLE LAKE.SALES.ORDERS (ID NUMBER(38, 0), PRICE NUMBER(10, 2))",
            "INSERT INTO LAKE.SALES.ORDERS VALUES (1, 9.99), (2, 0.50), (3, NULL)",
        ]:
            session.cursor().execute(statement)
    print(connection["port"], flush=True)
    sys.stdin.read()
