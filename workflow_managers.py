from collections import namedtuple
from contextlib import closing
import sqlite3
import requests
from prefect import task, Flow


@task
def get_complaint_data():
    url = "https://www.consumerfinance.gov/data-research/consumer-complaints/search/api/v1/"
    params = {"size": 10}

    response = requests.get(url, params=params)
    data = response.json()

    return data.get("hits", {}).get("hits", [])


@task
def parse_complaint_data(raw):

    complaints = []
    Complaint = namedtuple(
        'Complaint',
        ['date_received', 'state', 'product', 'company', 'complaint_what_happened']
    )

    for row in raw:
        source = row.get('_source', {})

        this_complaint = Complaint(
            date_received=source.get('date_received', 'Unknown'),
            state=source.get('state', 'Unknown'),
            product=source.get('product', 'Unknown'),
            company=source.get('company', 'Unknown'),
            complaint_what_happened=source.get(
                'complaint_what_happened',
                "no description provided"
            )
        )

        complaints.append(this_complaint)

    return complaints


@task
def store_complaints(parsed):

    create_script = '''
    CREATE TABLE IF NOT EXISTS complaint (
        timestamp TEXT,
        state TEXT,
        product TEXT,
        company TEXT,
        complaint_what_happened TEXT,
        PRIMARY KEY (timestamp, state, company)
    );
    '''

    insert_cmd = '''
    INSERT OR IGNORE INTO complaint VALUES (?, ?, ?, ?, ?);
    '''

    with closing(sqlite3.connect("cfpbcomplaints.db")) as conn:
        with closing(conn.cursor()) as cursor:

            cursor.executescript(create_script)

            cursor.executemany(
                insert_cmd,
                [tuple(c) for c in parsed]
            )

            conn.commit()


with Flow("my etl flow") as f:
    raw = get_complaint_data()
    parsed = parse_complaint_data(raw)
    store_complaints(parsed)


if __name__ == "__main__":
    f.run()