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


# 1. Create the table with the full dataset (no LIMIT)
cur.execute('''
CREATE TABLE updates_check_monitoring AS
SELECT ecosia_site_id, contract_number_match_airtable, monitor_check
FROM getodk_entities_upload_table_registrations
WHERE monitor_check = '1';''')

cur.execute('''UPDATE updates_check_monitoring
SET monitor_check = '0';''')

# Set all sites that need to be monitored to 1
cur.execute('''UPDATE updates_check_monitoring
SET monitor_check = '1'
WHERE ecosia_site_id = ANY(%s) OR
contract_number_match_airtable = ANY(%s);''', (list_identifiers, list_contracts))

conn.commit()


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

table_name = "selection_uploads_registrations"

# uuid_dict = {}
#
# # get the uuid's from the entity list to update:
# response = requests.get(
#     f"{BASE_URL}/v1/projects/{PROJECT_ID}/datasets/{DATASET_NAME}/entities",
#     headers=headers
# )
#
# response.raise_for_status()
#
#
# entities = response.json()
# uuid_dict = {entity["uuid"]: entity["currentVersion"]["label"] for entity in entities}
# print(uuid_dict)



all_entities = []
url = f"{BASE_URL}/v1/projects/{PROJECT_ID}/datasets/{DATASET_NAME}.svc/Entities?$top=500&$select=__id,label"

while url:
    response = requests.get(url, headers=headers)
    response.raise_for_status()
    data = response.json()
    all_entities.extend(data["value"])

    # Follow the next page link if it exists
    next_link = data.get("@odata.nextLink")
    if next_link:
        # Strip the base URL, keep only the part after /v1/
        url = BASE_URL + "/v1/" + next_link.split("/v1/")[1]
    else:
        url = None

uuid_dict = {entity["__id"]: entity["label"] for entity in all_entities}
print(uuid_dict)



# # This statement also closes the cursor so for the update, I need to reopen the cursor.
# with conn.cursor(cursor_factory=RealDictCursor) as cur:
#     cur.execute(f'SELECT * FROM "{table_name}"')
#     rows = cur.fetchall()
#


# # Create updates
# updates = []
#
# for row in rows:
#
#     # Extract UUID
#     uuid = str(row["label"])
#
#     # Extract label (if available)
#     label = row.get("label")
#
#     # Put all other columns into data
#     data = {
#         column: str(value) if value is not None else None
#         for column, value in row.items()
#         if column not in ("uuid", "label")
#     }
#
#     update = {
#         "uuid": uuid,
#         "data": data
#     }
#
#     # Only include label if it exists
#     if label is not None:
#         update["label"] = str(label)
#
#     updates.append(update)
#
# # Build final payload
# payload = {
#     "updates": updates,
#     "source": {
#         "name": "update sites to be monitored"
#     }
# }
#
#
# update_response = requests.post(
#     #f"{BASE_URL}/projects/{PROJECT_ID}/datasets/{DATASET_NAME}/entities/{entity_uuid}",
#     f"{BASE_URL}/v1/projects/{PROJECT_ID}/datasets/{DATASET_NAME}/entities",
#     headers={"Authorization": f"Bearer {token}"},
#     json=payload
# )
#
# update_response.raise_for_status()
#
# print(update_response.json())
