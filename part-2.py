from DbConnector import DbConnector
from tabulate import tabulate
from math import radians, sin, cos, asin, sqrt
from collections import defaultdict

# -------------------------
# Utilities
# -------------------------
def haversine_km(lon1, lat1, lon2, lat2):
    """Great-circle distance in kilometers."""
    lon1, lat1, lon2, lat2 = map(radians, [lon1, lat1, lon2, lat2])
    dlon = lon2 - lon1
    dlat = lat2 - lat1
    a = sin(dlat/2.0)**2 + cos(lat1)*cos(lat2)*sin(dlon/2.0)**2
    c = 2 * asin(sqrt(a))
    return 6371.0088 * c  # Earth mean radius (km)

def print_section(title):
    print("\n" + "-"*len(title))
    print(title)
    print("-"*len(title))

# -------------------------
# Main program
# -------------------------
class Part2:
    def __init__(self):
        self.connection = DbConnector(
            HOST="127.0.0.1",
            DATABASE="tdt4225",
            USER="tdt4225_user",
            PASSWORD="tdt4225_pw"
        )
        self.db = self.connection.db_connection
        self.cur = self.connection.cursor

    # ----------------------------------------------------------
    # 0) Build / refresh per-trip metrics (distance & duration)
    # ----------------------------------------------------------
    def build_metrics(self):
        """
        Builds trip_metrics by streaming all trajectory points once,
        computing distance per trip, then inserting after the read is done.
        This avoids 'Unread result found' errors.
        """
        print_section("Building trip_metrics (distance & duration)")
        self.cur.execute("""
            CREATE TABLE IF NOT EXISTS trip_metrics (
                trip_id VARCHAR(64) PRIMARY KEY,
                duration_sec INT NOT NULL,
                distance_km  DOUBLE NOT NULL
            ) ENGINE=InnoDB
        """)
        self.db.commit()

        # Load durations
        print("Loading durations from trip...")
        self.cur.execute("SELECT trip_id, GREATEST(n_points-1,0)*15 AS duration_sec FROM trip")
        durations = dict(self.cur.fetchall())

        # Stream points and accumulate distances in Python dict
        print("Streaming trajectory points to compute distances...")
        cur_read = self.db.cursor(buffered=False)
        cur_read.execute("""
            SELECT trip_id, seq, lon, lat
            FROM trajectory_point
            ORDER BY trip_id, seq
        """)

        distances = {}
        last_trip, last_lon, last_lat, dist_acc = None, None, None, 0.0
        count = 0

        for trip_id, seq, lon, lat in cur_read:
            if trip_id != last_trip:
                if last_trip is not None:
                    distances[last_trip] = dist_acc
                last_trip, last_lon, last_lat = trip_id, lon, lat
                dist_acc = 0.0
            else:
                dist_acc += haversine_km(last_lon, last_lat, lon, lat)
                last_lon, last_lat = lon, lat

            count += 1
            if count % 5_000_000 == 0:
                print(f"  processed {count:,} points...")

        if last_trip is not None:
            distances[last_trip] = dist_acc

        cur_read.close()
        print(f"Done streaming. Computed distances for {len(distances):,} trips")

        # Insert metrics after the read is done
        print("Inserting into trip_metrics...")
        insert_sql = "REPLACE INTO trip_metrics (trip_id, duration_sec, distance_km) VALUES (%s,%s,%s)"
        data = [(tid, int(durations.get(tid,0)), dist) for tid, dist in distances.items()]
        self.cur.executemany(insert_sql, data)
        self.db.commit()
        print(f"Done. Metrics rows inserted: {len(data):,}")

        # Helpful indexes
        # Drop first (no error if it doesn’t exist), then recreate
        try:
            self.cur.execute("DROP INDEX idx_tm_duration ON trip_metrics")
        except:
             pass
        try:
            self.cur.execute("DROP INDEX idx_tm_distance ON trip_metrics")
        except:
            pass

        self.cur.execute("CREATE INDEX idx_tm_duration ON trip_metrics(duration_sec)")
        self.cur.execute("CREATE INDEX idx_tm_distance ON trip_metrics(distance_km)")

    # ----------------------------------------------------------
    # Q1: How many taxis, trips, and total GPS points are there?
    # ----------------------------------------------------------
    def q1(self):
        print_section("Q1: How many taxis, trips, and total GPS points?")
        self.cur.execute("""
            SELECT
              (SELECT COUNT(DISTINCT taxi_id) FROM trip) AS taxis,
              (SELECT COUNT(*) FROM trip)                AS trips,
              (SELECT COUNT(*) FROM trajectory_point)    AS total_points
        """)
        rows = self.cur.fetchall()
        print(tabulate(rows, headers=["taxis","trips","total_points"], tablefmt="github"))

    # ----------------------------------------------------------
    # Q2: Average number of trips per taxi
    # ----------------------------------------------------------
    def q2(self):
        print_section("Q2: Average number of trips per taxi")
        self.cur.execute("""
            SELECT AVG(cnt) AS avg_trips_per_taxi
            FROM (
              SELECT taxi_id, COUNT(*) AS cnt
              FROM trip
              GROUP BY taxi_id
            ) t
        """)
        rows = self.cur.fetchall()
        print(tabulate(rows, headers=["avg_trips_per_taxi"], tablefmt="github"))

    # ----------------------------------------------------------
    # Q3: Top 20 taxis with most trips
    # ----------------------------------------------------------
    def q3(self):
        print_section("Q3: Top 20 taxis with the most trips")
        self.cur.execute("""
            SELECT taxi_id, COUNT(*) AS trips
            FROM trip
            GROUP BY taxi_id
            ORDER BY trips DESC, taxi_id
            LIMIT 20
        """)
        rows = self.cur.fetchall()
        print(tabulate(rows, headers=["taxi_id","trips"], tablefmt="github"))

    # ----------------------------------------------------------
    # Q4a: Most used call type per taxi
    # ----------------------------------------------------------
    def q4a(self):
        print_section("Q4a: Most used call type per taxi")
        self.cur.execute("""
            WITH counts AS (
              SELECT taxi_id, call_type, COUNT(*) AS c
              FROM trip
              GROUP BY taxi_id, call_type
            ),
            ranked AS (
              SELECT c.*, ROW_NUMBER() OVER (PARTITION BY taxi_id ORDER BY c DESC, call_type) AS rn
              FROM counts c
            )
            SELECT taxi_id, call_type AS most_used_call_type, c AS trips_using_that_type
            FROM ranked
            WHERE rn = 1
            ORDER BY taxi_id
        """)
        rows = self.cur.fetchall()
        print(tabulate(rows, headers=["taxi_id","most_used_call_type","trips_using_that_type"], tablefmt="github"))

    # ----------------------------------------------------------
    # Q4b: For each call type: avg duration, avg distance, and share of trips per time band
    # ----------------------------------------------------------
    def q4b(self):
        print_section("Q4b: Averages & time-band shares per call type")
        # duration & distance by call type
        self.cur.execute("""
            SELECT
              t.call_type,
              AVG(tm.duration_sec) AS avg_duration_sec,
              AVG(tm.distance_km)  AS avg_distance_km
            FROM trip t
            JOIN trip_metrics tm ON tm.trip_id = t.trip_id
            GROUP BY t.call_type
            ORDER BY t.call_type
        """)
        part1 = self.cur.fetchall()

        # shares by time band
        self.cur.execute("""
            SELECT
              t.call_type,
              CASE
                WHEN HOUR(t.start_time) < 6  THEN '00-06'
                WHEN HOUR(t.start_time) < 12 THEN '06-12'
                WHEN HOUR(t.start_time) < 18 THEN '12-18'
                ELSE '18-24'
              END AS time_band,
              COUNT(*) AS trips
            FROM trip t
            GROUP BY t.call_type, time_band
        """)
        band_counts = self.cur.fetchall()

        # total per call_type
        self.cur.execute("SELECT call_type, COUNT(*) FROM trip GROUP BY call_type")
        totals = dict(self.cur.fetchall())

        # pivot shares
        bands = ["00-06","06-12","12-18","18-24"]
        shares = {ct: {b: 0.0 for b in bands} for ct in ["A","B","C"]}
        for ct, band, cnt in band_counts:
            shares[ct][band] = cnt / totals[ct]

        # merge tables for printing
        rows = []
        for ct, avg_dur, avg_km in part1:
            rows.append([
                ct,
                round(avg_dur, 2),
                round(avg_km, 4),
                round(shares[ct]["00-06"], 4),
                round(shares[ct]["06-12"], 4),
                round(shares[ct]["12-18"], 4),
                round(shares[ct]["18-24"], 4),
            ])
        print(tabulate(
            rows,
            headers=["call_type","avg_duration_sec","avg_distance_km","share_00_06","share_06_12","share_12_18","share_18_24"],
            tablefmt="github"
        ))

    # ----------------------------------------------------------
    # Q5: Taxis with most total hours and total distance (order by total hours)
    # ----------------------------------------------------------
    def q5(self):
        print_section("Q5: Taxis by total hours (and total distance)")
        self.cur.execute("""
            SELECT
              t.taxi_id,
              SUM(tm.duration_sec)/3600.0 AS total_hours,
              SUM(tm.distance_km)        AS total_km,
              COUNT(*)                   AS trips
            FROM trip t
            JOIN trip_metrics tm ON tm.trip_id = t.trip_id
            GROUP BY t.taxi_id
            ORDER BY total_hours DESC
            LIMIT 20
        """)
        rows = self.cur.fetchall()
        print(tabulate(rows, headers=["taxi_id","total_hours","total_km","trips"], tablefmt="github"))

    # ----------------------------------------------------------
    # Q6: Trips that passed within 100m of City Hall (-8.62911, 41.15794)
    #      (bounding box prefilter in SQL + precise Haversine in Python)
    # ----------------------------------------------------------
    def q6(self):
        print_section("Q6: Trips within 100m of Porto City Hall")
        hall_lon, hall_lat = -8.62911, 41.15794
        m100_km = 0.1

        # ~100m bounding box (very small deltas)
        # 1 deg lat ~ 111 km; 1 deg lon ~ 85 km around Porto
        dlat = 0.1 / 111.0
        dlon = 0.1 / 85.0
        min_lat, max_lat = hall_lat - dlat*5, hall_lat + dlat*5
        min_lon, max_lon = hall_lon - dlon*5, hall_lon + dlon*5

        # prefilter by bbox
        self.cur.execute(f"""
            SELECT tp.trip_id, tp.lon, tp.lat
            FROM trajectory_point tp
            WHERE tp.lat BETWEEN {min_lat} AND {max_lat}
              AND tp.lon BETWEEN {min_lon} AND {max_lon}
        """)

        close_trips = set()
        for trip_id, lon, lat in self.cur:
            if haversine_km(lon, lat, hall_lon, hall_lat) <= m100_km:
                close_trips.add(trip_id)

        rows = [[t] for t in sorted(close_trips)]
        print(tabulate(rows[:50], headers=["trip_id (first 50)"], tablefmt="github"))
        print(f"Total trips within 100m: {len(close_trips):,}")

    # ----------------------------------------------------------
    # Q7: Number of invalid trips (<3 points)
    # ----------------------------------------------------------
    def q7(self):
        print_section("Q7: Number of invalid trips (<3 points)")
        self.cur.execute("""
            SELECT COUNT(*) FROM porto_raw
            WHERE JSON_LENGTH(POLYLINE) < 3
        """)
        rows = self.cur.fetchall()
        print(tabulate(rows, headers=["invalid_trips"], tablefmt="github"))

    # ----------------------------------------------------------
    # Q8: Pairs of different taxis within 5m and within 5s at least once
    # NOTE: points are sampled every 15s; "within 5s" typically means same timestamp.
    # ----------------------------------------------------------
    def q8(self):
        print_section("Q8: Taxi pairs within 5m & 5s (first 50 pairs)")
        # Candidate pairs at the same timestamp (join trajectory_point with itself via (ts))
        # Join to trip to get taxi_id, and avoid same taxi.
        self.cur.execute("""
            SELECT t1.taxi_id, t2.taxi_id, p1.lon, p1.lat, p2.lon, p2.lat, p1.ts
            FROM trajectory_point p1
            JOIN trip t1 ON t1.trip_id = p1.trip_id
            JOIN trajectory_point p2 ON p2.ts = p1.ts AND p2.trip_id <> p1.trip_id
            JOIN trip t2 ON t2.trip_id = p2.trip_id
            WHERE t1.taxi_id < t2.taxi_id   -- avoid duplicates (A,B) and (B,A)
            LIMIT 200000
        """)

        seen = set()   # (taxiA, taxiB)
        examples = []
        for a, b, lon1, lat1, lon2, lat2, ts in self.cur:
            dist_m = haversine_km(lon1, lat1, lon2, lat2) * 1000.0
            if dist_m <= 5.0:
                key = (a, b)
                if key not in seen:
                    seen.add(key)
                    if len(examples) < 50:
                        examples.append([a, b, round(dist_m,2), ts])

        print(tabulate(examples, headers=["taxi_a","taxi_b","min_dist_m","timestamp (same 15s tick)"], tablefmt="github"))
        print(f"Total unique taxi pairs found (within 5m & ~5s): {len(seen):,}")

    # ----------------------------------------------------------
    # Q9: Trips that start one calendar day and end the next (midnight crossers)
    # ----------------------------------------------------------
    def q9(self):
        print_section("Q9: Midnight crossers")
        self.cur.execute("""
            SELECT
              t.trip_id,
              t.taxi_id,
              t.start_time,
              DATE_ADD(t.start_time, INTERVAL GREATEST(n_points-1,0)*15 SECOND) AS end_time
            FROM trip t
            WHERE DATE(t.start_time) <> DATE(DATE_ADD(t.start_time, INTERVAL GREATEST(n_points-1,0)*15 SECOND))
            LIMIT 50
        """)
        rows = self.cur.fetchall()
        print(tabulate(rows, headers=["trip_id","taxi_id","start_time","end_time"], tablefmt="github"))

        self.cur.execute("""
            SELECT COUNT(*)
            FROM trip t
            WHERE DATE(t.start_time) <> DATE(DATE_ADD(t.start_time, INTERVAL GREATEST(n_points-1,0)*15 SECOND))
        """)
        total = self.cur.fetchall()
        print(tabulate(total, headers=["total_midnight_crossers"], tablefmt="github"))

    # ----------------------------------------------------------
    # Q10: Circular trips (start & end within 50m)
    # ----------------------------------------------------------
    def q10(self):
        print_section("Q10: Circular trips (start/end within 50m)")
        # Get first and last points (seq=0 and seq=max) per trip
        # First points:
        self.cur.execute("""
            WITH last_seq AS (
              SELECT trip_id, MAX(seq) AS last_seq
              FROM trajectory_point
              GROUP BY trip_id
            )
            SELECT p0.trip_id, p0.lon AS start_lon, p0.lat AS start_lat,
                   pN.lon AS end_lon,   pN.lat AS end_lat
            FROM trajectory_point p0
            JOIN last_seq ls ON ls.trip_id = p0.trip_id
            JOIN trajectory_point pN ON pN.trip_id = p0.trip_id AND pN.seq = ls.last_seq
            WHERE p0.seq = 0
        """)
        circular = []
        count_total = 0
        for trip_id, s_lon, s_lat, e_lon, e_lat in self.cur:
            count_total += 1
            if haversine_km(s_lon, s_lat, e_lon, e_lat) <= 0.05:  # 50 m
                if len(circular) < 50:
                    circular.append([trip_id, round(haversine_km(s_lon,s_lat,e_lon,e_lat)*1000,2)])
        print(tabulate(circular, headers=["trip_id","start_end_distance_m (<=50)"], tablefmt="github"))
        print(f"Circular trips (first 50 shown). Scanned trips: {count_total:,}")

    # ----------------------------------------------------------
    # Q11: Average idle time between consecutive trips per taxi (top 20)
    # ----------------------------------------------------------
    def q11(self):
        print_section("Q11: Top 20 taxis by average idle time between trips")
        # Compute end_time via duration, then lag/lead to next start_time
        self.cur.execute("""
            WITH trips AS (
              SELECT
                taxi_id,
                trip_id,
                start_time,
                DATE_ADD(start_time, INTERVAL GREATEST(n_points-1,0)*15 SECOND) AS end_time
              FROM trip
            ),
            gaps AS (
              SELECT
                taxi_id,
                trip_id,
                TIMESTAMPDIFF(SECOND, end_time,
                               LEAD(start_time) OVER (PARTITION BY taxi_id ORDER BY start_time)) AS idle_sec
              FROM trips
            )
            SELECT taxi_id, AVG(idle_sec) AS avg_idle_sec, COUNT(*) AS gaps_count
            FROM gaps
            WHERE idle_sec IS NOT NULL AND idle_sec >= 0
            GROUP BY taxi_id
            ORDER BY avg_idle_sec DESC
            LIMIT 20
        """)
        rows = self.cur.fetchall()
        print(tabulate(rows, headers=["taxi_id","avg_idle_sec","gaps_count"], tablefmt="github"))

    # ----------------------------------------------------------
    def close(self):
        self.connection.close_connection()


def main():
    p = Part2()
    try:
        # Build (or refresh) the per-trip metrics once
        p.build_metrics()

        # Answer Q1..Q11
        p.q1()
        p.q2()
        p.q3()
        p.q4a()
        p.q4b()
        p.q5()
        p.q6()
        p.q7()
        p.q8()
        p.q9()
        p.q10()
        p.q11()
    finally:
        p.close()

if __name__ == "__main__":
    main()