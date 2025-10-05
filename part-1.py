from DbConnector import DbConnector
from tabulate import tabulate

class Part1:
    def __init__(self):
        self.connection = DbConnector(
            HOST="127.0.0.1",
            DATABASE="tdt4225",
            USER="tdt4225_user",
            PASSWORD="tdt4225_pw"
        )
        self.db_connection = self.connection.db_connection
        self.cursor = self.connection.cursor

    def run_queries(self):
        queries = {
            "Antall trips, unike taxis, totalt GPS-punkter": """
                SELECT 
                  COUNT(*) AS trips,
                  COUNT(DISTINCT TAXI_ID) AS taxis,
                  SUM(JSON_LENGTH(POLYLINE)) AS total_points
                FROM porto_raw;
            """,
            "Fordeling CALL_TYPE": """
                SELECT CALL_TYPE, COUNT(*) AS trips
                FROM porto_raw
                GROUP BY CALL_TYPE;
            """,
            "Fordeling DAYTYPE": """
                SELECT DAYTYPE, COUNT(*) AS trips
                FROM porto_raw
                GROUP BY DAYTYPE;
            """,
            "Antall trips med MISSING_DATA": """
                SELECT MISSING_DATA, COUNT(*) AS trips
                FROM porto_raw
                GROUP BY MISSING_DATA;
            """,
            "Invalid trips (<3 GPS-punkter)": """
                SELECT COUNT(*) AS invalid_trips
                FROM porto_raw
                WHERE JSON_LENGTH(POLYLINE) < 3;
            """
        }

        for description, query in queries.items():
            print(f"\n--- {description} ---")
            self.cursor.execute(query)
            rows = self.cursor.fetchall()
            print(tabulate(rows, headers=self.cursor.column_names))

    def close(self):
        self.connection.close_connection()

def main():
    program = Part1()
    try:
        program.run_queries()
    finally:
        program.close()

if __name__ == "__main__":
    main()