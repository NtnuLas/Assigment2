import json
from DbConnector import DbConnector

BATCH = 5000

def main():
    dbc = DbConnector(HOST="127.0.0.1", DATABASE="tdt4225",
                      USER="tdt4225_user", PASSWORD="tdt4225_pw")
    conn, cur = dbc.db_connection, dbc.cursor

    # 1. Hent alle trips i minnet
    print("Fetching trips...")
    cur.execute("""
        SELECT r.TRIP_ID, r.POLYLINE, r.`TIMESTAMP`
        FROM porto_raw r
        JOIN trip t ON t.trip_id = r.TRIP_ID
    """)
    trips = cur.fetchall()
    print(f"Fetched {len(trips)} trips")

    # 2. Forbered insert
    insert_sql = """
        INSERT IGNORE INTO trajectory_point (trip_id, seq, lon, lat, ts)
        VALUES (%s,%s,%s,%s,%s)
    """

    # 3. Loop gjennom trips og batch insert
    buf = []
    processed = 0
    for trip_id, poly, ts0 in trips:
        if not poly:
            continue
        try:
            pts = json.loads(poly)
        except Exception:
            continue
        for i, (lon, lat) in enumerate(pts):
            ts = ts0 + i*15 if ts0 is not None else 0
            buf.append((trip_id, i, float(lon), float(lat), ts))
        # når bufferen er stor nok → skriv til DB
        if len(buf) >= BATCH:
            cur.executemany(insert_sql, buf)
            conn.commit()
            processed += len(buf)
            print(f"Inserted {processed} points...")
            buf = []
    # skriv ut rest
    if buf:
        cur.executemany(insert_sql, buf)
        conn.commit()
        processed += len(buf)

    print(f"Done! Total points inserted: {processed}")
    dbc.close_connection()

if __name__ == "__main__":
    main()