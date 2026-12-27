from shapely import wkt
from shapely import wkb
from shapely.ops import transform
from shapely.geometry import shape
from shapely.geometry import Point
#from shapely.affinity import flip
import psycopg2.extras
from pyodk.client import Client
from pyodk.errors import PyODKError
import logging
import pandas as pd
import requests
import psycopg2
from sqlalchemy import create_engine
import requests
import os
from psycopg2.extras import RealDictCursor


# Retrieve environment variables
BASE_URL = "https://ecosia.getodk.cloud"
EMAIL = "edmond.muller@ecosia.org"
username = os.environ["ODK_CENTRAL_USERNAME"]
PASSWORD = os.environ["ODK_CENTRAL_PASSWORD"]
PROJECT_ID = 1
DATASET_NAME = "registration_trees"


# default_project_id = 1
#
# # Define the file content
# file_content = f"""[central]
# base_url = "{base_url}"
# username = "{username}"
# password = "{password}"
# default_project_id = {default_project_id}
# """



# # Define a writable path (/app/tmp is a writable directory on Heroku)
# file_path = "/app/tmp/pyodk_config.ini"
#
# # Create the directory if it doesn't exist
# os.makedirs(os.path.dirname(file_path), exist_ok=True)
#
# # Write the configuration to the file
# with open(file_path, "w") as file:
#     file.write(file_content)


# Connect to the Postgresql database on Heroku
conn = psycopg2.connect(os.environ["DATABASE_URL"], sslmode='require')
cur = conn.cursor()

#Create empty contract list to collect all activated contracts for monitoring
list_contracts = []
list_identifiers = []

# Connect to Airtable
auth_token = os.environ["TOKEN_AIRTABLE"]
headers = {"Authorization": f"Bearer {auth_token}"}
url_contracts = os.environ["URL_AIRTABLE_CONTRACTS"]
response = requests.get(url_contracts, headers=headers)
data_contracts = response.json()


# Pagination function to parse through all Airtable pages (Each Airtable page has 100 rows).
global offset
offset = '0'
result = []
desired_users = {}

while True :
    url = "https://api.airtable.com/v0/appkx2PPsqz3axWDy/Contracts"

    try :
        response= requests.get(url +'?offset=' + offset, headers=headers)
        response_Table = response.json()
        records = list(response_Table['records'])
        result.append(records)
        #print(records[0]['fields']['Username'] , len(records))

        try :
            offset = response_Table['offset']

        except Exception as ex:
            break

    except error as e:
        print('Error: ', e)

count = 0

# Get the results from the pagination function
for x in result:
    for y in x:
        #print(y)
        contracts = y['fields']['ID']
        contract_id = str(contracts)+'.00'
        #print(contracts)
        try:
            confirmation_monitoring = y['fields']['monitor?']
            #print(confirmation_monitoring)
            if confirmation_monitoring is True: # Returns true if activated. If not activated it loops into the python Except
                try:
                    check_availability_identifiers_akvo = y['fields']['sites for monitor']
                except KeyError:
                # Only store contract numbers where no identifier is given. If an identifier is given, no contract number must be added to the list/tuple
                    list_contracts.append(contract_id)
                    #tuple_contracts_to_monitor = tuple(list_contracts)
                    #print("TEST 3 contracts: ", list_contracts)
                else:
                    list_identifiers_specific_to_monitor = y['fields']['sites for monitor'].split(",")
                    count_identifiers = 0
                    for x in list_identifiers_specific_to_monitor:
                        list_identifiers.append(x)

        except KeyError:
            continue


tuple_contracts = tuple(list_contracts)
list_identifiers_clean = []
for i in list_identifiers:
    j = ''.join(i.split())  # Removes ALL whitespace (spaces, tabs, newlines, etc.)
    list_identifiers_clean.append(j)

tuple_identifiers = tuple(list_identifiers_clean)


# 0. Drop table first to create a new one
cur.execute('''DROP TABLE IF EXISTS updates_check_monitoring;''')

cur.execute('''DROP TABLE IF EXISTS downloads_uuids_entities_registration_trees;''')

# 1. Create the table with the full dataset (no LIMIT)
cur.execute('''
CREATE TABLE updates_check_monitoring AS
SELECT label, ecosia_site_id, contract_number_match_airtable, monitor_check
FROM getodk_entities_upload_table_registrations;''')
#WHERE monitor_check = '1';''')

cur.execute('''UPDATE updates_check_monitoring
SET monitor_check = '0';''')

# Set all sites that need to be monitored to 1 by input from Airtable
cur.execute('''UPDATE updates_check_monitoring
SET monitor_check = '1'
WHERE ecosia_site_id = ANY(%s) OR
contract_number_match_airtable = ANY(%s);''', (list_identifiers, list_contracts))

conn.commit()

# # Select all sites where monitoring check is 1:
# cur.execute('''SELECT label, contract_number_match_airtable, monitor_check
# FROM updates_check_monitoring
# WHERE monitor_check = '1';'''

# conn.commit()

# 1. Create the table to store the downloaded uuid's and label from the entity list 'regisrtation_trees' on ODK Central
cur.execute('''CREATE TABLE downloads_uuids_entities_registration_trees (uuid_entity TEXT, label TEXT);''')


# 1. Log in to get a session bearer token
auth_response = requests.post(
    f"{BASE_URL}/v1/sessions",json={"email": EMAIL, "password": PASSWORD},
)

auth_response.raise_for_status()

token = auth_response.json()["token"]

headers = {
    "Authorization": f"Bearer {token}",
    "Accept": "application/json",
}

table_name = "registration_trees"

all_entities = []
url = f"{BASE_URL}/v1/projects/{PROJECT_ID}/datasets/{DATASET_NAME}.svc/Entities?$top=1000"
print(url)

uuid_dict = {entity["__id"]: entity["label"] for entity in all_entities}
print(uuid_dict)

while url:
    response = requests.get(url, headers=headers)
    if not response.ok:
        print(response.status_code, response.text)
    response.raise_for_status()

    data = response.json()
    entities = data.get("value", [])
    print(f"Fetched {len(entities)} entities from {url}")

    if not entities:
        break

    for entity in entities:
        # 1. Build the dictionary for this single row
        row_data = {"uuid_entity": entity["__id"],  # Use a safe column name (avoid reserved words if possible)
            "label": entity["label"]}
        print(row_data)

        # 2. Build the query for this single row
        columns = ", ".join(row_data.keys())
        placeholders = ", ".join(["%s"] * len(row_data))  # Use len(row_data), not len(data)
        sql = f"INSERT INTO downloads_uuids_entities_registration_trees ({columns}) VALUES ({placeholders})"
        # Execute the query with the values
        cur.execute(sql, list(row_data.values()))
        conn.commit()

    url = data.get("@odata.nextLink")



# Join the monitoring sites from Airtable with the UUID's from the entity list to create a table
# (with uuid's) that can be updated
with conn.cursor(cursor_factory=RealDictCursor) as cur:
    cur.execute('''SELECT DISTINCT a.uuid_entity, a.label, b.monitor_check FROM downloads_uuids_entities_registration_trees a
    JOIN updates_check_monitoring b
    ON a.label = b.label
    where b.monitor_check = '1';''')

    rows = cur.fetchall()


BATCH_SIZE = 1000  # Adjust based on your server's performance/timeouts
url = f"{BASE_URL}/v1/projects/{PROJECT_ID}/datasets/{DATASET_NAME}/entities"
headers = {"Authorization": f"Bearer {token}"}

updates = [
    {
        "uuid": str(row["uuid_entity"]),
        "data": {
            "monitor_check": "" if row["monitor_check"] is None else str(row["monitor_check"])
        },
    } for row in rows]

for i in range(0, len(updates), BATCH_SIZE):
    batch = updates[i : i + BATCH_SIZE]
    payload = {
        "updates": batch,
        "source": {
            "name": "updates_check_monitoring"
        },
    }

    response = requests.post(url, headers=headers, json=payload)
    response.raise_for_status()
    print(f"Updated batch {i // BATCH_SIZE + 1} ({len(batch)} entities)")


# # Create updates
# updates = [
#     {
#         "uuid": str(row["uuid_entity"]),
#         "data": {
#             "monitor_check": "" if row["monitor_check"] is None else str(row["monitor_check"])
#         },
#     } for row in rows]
#
# payload = {
#     "updates": updates,
#     "source": {
#         "name": "updates_check_monitoring"
#     },
# }
#
#
# update_response = requests.post(
#     #f"{BASE_URL}/projects/{PROJECT_ID}/datasets/{DATASET_NAME}/entities/{entity_uuid}",
#     f"{BASE_URL}/v1/projects/{PROJECT_ID}/datasets/{DATASET_NAME}/entities",
#     headers={"Authorization": f"Bearer {token}"},
#     json=payload
#
# )

update_response.raise_for_status()

print(update_response.json())
