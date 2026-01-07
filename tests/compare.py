import sqlite3
import mysql.connector
from decimal import Decimal
from datetime import datetime

# 1. Setup Connections
sqlite_conn = sqlite3.connect("data/ai_profiles.sqlite")
mariadb_conn = mysql.connector.connect(
    host="127.0.0.1",
    user="user",
    password="0000",
    database="template"
)

# 2. Define a function to normalize data for comparison
def normalize(row):
    """
    Converts database specific types (datetime, decimal) to standard strings
    so they can be compared strictly.
    """
    cleaned_row = []
    for item in row:
        # 1. Handle None/NULL
        if item is None:
            cleaned_row.append("NULL")

        elif isinstance(item, str) and len(item) > 19. and item[0:2] == "20":
            cleaned_row.append(item.replace("T", " ")[:19])

        elif isinstance(item, datetime):
            # MariaDB returns datetime objects, SQLite returns strings.
            # Convert MariaDB datetime to string format matching SQLite usually: 'YYYY-MM-DD HH:MM:SS'
            cleaned_row.append(item.strftime('%Y-%m-%d %H:%M:%S'))

        elif isinstance(item, float) or isinstance(item, Decimal):
            # Convert to float and round to 5 digits
            cleaned_row.append(round(float(item), 5))
        elif isinstance(item, int):
            # MariaDB TinyInt (Booleans) are ints.
            cleaned_row.append(item)
        else:
            cleaned_row.append(str(item))
    return cleaned_row

# 3. Fetch and Compare
s_cursor = sqlite_conn.cursor()
m_cursor = mariadb_conn.cursor()

# Important: ORDER BY id ensures we compare the same rows
query = "SELECT * FROM ai_profiles ORDER BY id ASC"

print("Fetching SQLite data...")
s_cursor.execute(query)
sqlite_data = s_cursor.fetchall()

print("Fetching MariaDB data...")
m_cursor.execute(query)
mariadb_data = m_cursor.fetchall()

print(f"SQLite Rows: {len(sqlite_data)}")
print(f"MariaDB Rows: {len(mariadb_data)}")

if len(sqlite_data) != len(mariadb_data):
    print("❌ ERROR: Row counts do not match!")
    exit()

print("Starting row-by-row comparison...")

mismatch_count = 0
for i in range(len(sqlite_data)):
    # Normalize both rows
    s_row = normalize(sqlite_data[i])
    m_row = normalize(mariadb_data[i])

    if s_row != m_row:
        mismatch_count += 1
        print(f"❌ Mismatch at ID {s_row[0]}:") # Assuming ID is column 0
        print(f"   SQLite : {s_row}")
        print(f"   MariaDB: {m_row}")
        # Stop after 5 errors to avoid flooding console
        if mismatch_count >= 5: 
            break

if mismatch_count == 0:
    print("✅ SUCCESS: Tables match 100%!")
else:
    print(f"❌ FAILED: Found {mismatch_count} mismatches.")

sqlite_conn.close()
mariadb_conn.close()