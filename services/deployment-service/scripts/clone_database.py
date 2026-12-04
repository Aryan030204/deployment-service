# -*- coding: utf-8 -*-
"""
Standalone Database Clone Script
Replicates Target DB from Source DB with exact schemas tables dynamically based on master.brands and Kafka triggers.
"""

import os
import mysql.connector

from dotenv import load_dotenv

# Load .env relative from root
root_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
load_dotenv(os.path.join(root_dir, ".env"))

# DB Connection for creation setup (requires Create/Select permissions)
DB_HOST = os.getenv("MYSQL_ROOT_HOST", os.getenv("DB_HOST", "localhost"))
DB_USER = os.getenv("MYSQL_ROOT_USER", os.getenv("DB_USER", "root"))
DB_PASSWORD = os.getenv("MYSQL_ROOT_PASSWORD", os.getenv("DB_PASSWORD", ""))
DB_PORT = int(os.getenv("DB_PORT", "3306"))
MASTER_DB = os.getenv("MASTER_DB", "master")

def get_source_db_name():
    """
    Schema source for new tenants: TEMPLATE_DB if set, else the latest brand in master.brands.
    """
    template_db = os.getenv("TEMPLATE_DB", "").strip()
    if template_db:
        return template_db
    try:
        cnx = mysql.connector.connect(
            host=DB_HOST,
            user=DB_USER,
            password=DB_PASSWORD,
            port=DB_PORT,
            database=MASTER_DB,
            ssl_disabled=False
        )
        cursor = cnx.cursor()
        query = "SELECT db_name FROM brands ORDER BY id DESC LIMIT 1;"
        cursor.execute(query)
        result = cursor.fetchone()
        cursor.close()
        cnx.close()
        if result:
            return result[0]
        return None
    except Exception as e:
        print(f"❌ Error fetching source DB name: {e}")
        return None


def clone_database(source_db, target_db) -> bool:
    """
    Clones the source database structure into target database.
    Returns True only if the database exists and every base table was cloned.
    """
    if not source_db or not target_db:
        print("❌ Missing Source or Target Database name.")
        return False

    print(f"🔄 Starting cloning workflow: {source_db} ➡️ {target_db}")

    try:
        cnx = mysql.connector.connect(
            host=DB_HOST,
            user=DB_USER,
            password=DB_PASSWORD,
            port=DB_PORT,
            ssl_disabled=False
        )
    except Exception as e:
        print(f"❌ Critical error connecting for clone: {e}")
        return False

    try:
        cursor = cnx.cursor()

        # 1. Create target database if not exists
        create_db_sql = f"CREATE DATABASE IF NOT EXISTS `{target_db}`;"
        print(f"🛠️ Executing: {create_db_sql}")
        cursor.execute(create_db_sql)

        # 2. Fetch base tables from source database (views can't be cloned with LIKE)
        fetch_tables_sql = (
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = %s AND table_type = 'BASE TABLE';"
        )
        cursor.execute(fetch_tables_sql, (source_db,))
        tables = cursor.fetchall()

        if not tables:
            print(f"❌ No tables found in source database: {source_db}")
            return False

        print(f"📦 Found {len(tables)} tables to clone.")

        # 3. Create tables LIKE source tables
        failed = []
        for (table_name,) in tables:
            clone_sql = f"CREATE TABLE IF NOT EXISTS `{target_db}`.`{table_name}` LIKE `{source_db}`.`{table_name}`;"
            print(f"🛠️ Executing: {clone_sql}")
            try:
                cursor.execute(clone_sql)
            except Exception as e:
                print(f"❌ Error cloning table {table_name}: {e}")
                failed.append(table_name)

        cnx.commit()
        cursor.close()
        if failed:
            print(f"❌ Cloning incomplete: {len(failed)} table(s) failed: {', '.join(failed)}")
            return False
        print(f"✅ Cloning complete: {source_db} ➡️ {target_db}")
        return True

    except Exception as e:
        print(f"❌ Critical error during cloning: {e}")
        return False
    finally:
        cnx.close()


def resolve_target_db(data: dict) -> str:
    """The database name step 2 will create for this payload (upper-cased)."""
    target_db = (
        data.get("target_db_name")
        or data.get("brand_tag")
        or ((data.get("tenant_payload") or {}).get("database"))
        or data.get("brand_name")
    )
    return str(target_db).upper() if target_db else ""


def process_event(data: dict) -> bool:
    target_db = resolve_target_db(data)
    if not target_db:
        print("⚠️ Missing target_db_name/brand_tag/tenant_payload.database/brand_name in payload.")
        return False

    source_db = get_source_db_name()
    if not source_db:
        print("❌ Failed to resolve Source Database from master.brands.")
        return False

    if source_db.lower() == str(target_db).lower():
        print("❌ Source and Target databases are the same. Skipping clone.")
        return False

    if not clone_database(source_db, target_db):
        return False

    # Insert into master.brands
    brand_id = data.get("brand_id")
    brand_name = data.get("brand_name")
    if not (brand_id and brand_name):
        print("❌ Missing brand_id or brand_name in payload for master mapping.")
        return False
    try:
        print(f"🛠️ Updating master.brands for {brand_name} (ID: {brand_id})")
        cnx = mysql.connector.connect(
            host=DB_HOST,
            user=DB_USER,
            password=DB_PASSWORD,
            port=DB_PORT,
            database=MASTER_DB,
            ssl_disabled=False
        )
        cursor = cnx.cursor()
        insert_sql = "INSERT INTO brands (id, name, db_name) VALUES (%s, %s, %s) ON DUPLICATE KEY UPDATE name = IF(BINARY name != VALUES(name), VALUES(name), name), db_name = IF(BINARY db_name != VALUES(db_name), VALUES(db_name), db_name);"
        cursor.execute(insert_sql, (brand_id, brand_name.upper(), str(target_db).upper()))
        cnx.commit()
        cursor.close()
        cnx.close()
        print(f"✅ Inserted {brand_name} into master.brands successfully.")
    except Exception as e:
        print(f"❌ Error updating master.brands: {e}")
        return False

    return True

# Kafka Consumer logic was removed.
pass

if __name__ == "__main__":
    # run() logic removed.
    pass
