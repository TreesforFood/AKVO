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


# Retrieve environment variables
base_url = "https://ecosia.getodk.cloud"
username = os.environ["ODK_CENTRAL_USERNAME"]
password = os.environ["ODK_CENTRAL_PASSWORD"]

default_project_id = 1

# Define the file content
file_content = f"""[central]
base_url = "{base_url}"
username = "{username}"
password = "{password}"
default_project_id = {default_project_id}
"""

# Enable pyodk logging to see detailed error and request messages
# logging.basicConfig()
# pyodk_log = logging.getLogger("pyodk")
# pyodk_log.setLevel(logging.DEBUG)
# pyodk_log.propagate = True


# Define a writable path (/app/tmp is a writable directory on Heroku)
file_path = "/app/tmp/pyodk_config.ini"

# Create the directory if it doesn't exist
os.makedirs(os.path.dirname(file_path), exist_ok=True)

# Write the configuration to the file
with open(file_path, "w") as file:
    file.write(file_content)


# Connect to the Postgresql database on Heroku
conn = psycopg2.connect(os.environ["DATABASE_URL"], sslmode='require')
cur = conn.cursor()


###################################
#Create empty contract list to collect all activated contracts for monitoring
# list_contracts = []
# list_identifiers = []

# # Connect to Airtable
# auth_token = os.environ["TOKEN_AIRTABLE"]
# headers = {"Authorization": f"Bearer {auth_token}"}
# url_contracts = os.environ["URL_AIRTABLE_CONTRACTS"]
# response = requests.get(url_contracts, headers=headers)
# data_contracts = response.json()
#
#
# # Pagination function to parse through all Airtable pages (Each Airtable page has 100 rows).
# global offset
# offset = '0'
# result = []
# desired_users = {}
#
# while True :
#     url = "https://api.airtable.com/v0/appkx2PPsqz3axWDy/Contracts"
#
#     try :
#         response= requests.get(url +'?offset=' + offset, headers=headers)
#         response_Table = response.json()
#         records = list(response_Table['records'])
#         result.append(records)
#         #print(records[0]['fields']['Username'] , len(records))
#
#         try :
#             offset = response_Table['offset']
#
#         except Exception as ex:
#             break
#
#     except error as e:
#         print('Error: ', e)
#
# count = 0
#
# # Get the results from the pagination function
# for x in result:
#     for y in x:
#         #print(y)
#         contracts = y['fields']['ID']
#         contract_id = str(contracts)+'.00'
#         #print(contracts)
#         try:
#             confirmation_monitoring = y['fields']['monitor?']
#             #print(confirmation_monitoring)
#             if confirmation_monitoring is True: # Returns true if activated. If not activated it loops into the python Except
#                 try:
#                     check_availability_identifiers_akvo = y['fields']['sites for monitor']
#                 except KeyError:
#                 # Only store contract numbers where no identifier is given. If an identifier is given, no contract number must be added to the list/tuple
#                     list_contracts.append(contract_id)
#                     #tuple_contracts_to_monitor = tuple(list_contracts)
#                     #print("TEST 3 contracts: ", list_contracts)
#                 else:
#                     list_identifiers_specific_to_monitor = y['fields']['sites for monitor'].split(",")
#                     count_identifiers = 0
#                     for x in list_identifiers_specific_to_monitor:
#                         list_identifiers.append(x)
#
#         except KeyError:
#             continue
#
#
# tuple_contracts = tuple(list_contracts)
# list_identifiers_clean = []
# for i in list_identifiers:
#     j = ''.join(i.split())  # Removes ALL whitespace (spaces, tabs, newlines, etc.)
#     list_identifiers_clean.append(j)
#
# tuple_identifiers = tuple(list_identifiers_clean)


cur.execute('''DROP TABLE IF EXISTS selection_uploads_registrations;''')

# 1. Create the table with the full dataset (no LIMIT)
cur.execute(
    '''CREATE TABLE IF NOT EXISTS getodk_entities_upload_table_registrations AS

    WITH temp_contract_overview AS (

    SELECT DISTINCT(CONCAT('Organisation: ', LOWER(organisation), ' | Contract number: ', contract_number, ' | Site ID: ', REGEXP_REPLACE(id_planting_site, '[^a-zA-Z0-9 ]', '', 'g'), ' | Name owner: ', name_owner , ' | Ecosia site id: ', identifier_akvo)) AS label,

    CASE -- Fields can not be empty when uploaded to the entity list of ODK. If so, ODK gives a 'no string' error
    WHEN country NOTNULL
    THEN country
    ELSE 'Country unknown'
    END AS country,

    CASE -- Fields can not be empty when uploaded to the entity list of ODK. If so, ODK gives a 'no string' error
    WHEN organisation NOTNULL
    THEN organisation
    ELSE 'organisation_unknown'
    END AS organisation,

    id_planting_site,

    CASE -- Fields can not be empty when uploaded to the entity list of ODK. If so, ODK gives a 'no string' error
    WHEN name_owner NOTNULL
    THEN CONCAT(id_planting_site, ' | ', name_owner)
    WHEN name_owner = ''
    THEN CONCAT(id_planting_site, ' | owner unknown')
    WHEN name_owner ISNULL
    THEN CONCAT(id_planting_site, ' | owner unknown')
    END AS name_id_planting_site,

    '' AS geometry,

    CONCAT(
    CASE
        WHEN POSITION('.' IN contract_number::varchar(10)) > 0 THEN
        SUBSTRING(contract_number::varchar(10) FROM 1 FOR POSITION('.' IN contract_number::varchar(10)) - 1)
        ELSE
        contract_number::varchar(10)
    END,'.00') AS contract_number_match_airtable,

    contract_number::varchar(10),

    CASE -- Fields can not be empty when uploaded to the entity list of ODK. If so, ODK gives a 'no string' error
    WHEN submission NOTNULL
    THEN TO_CHAR(submission, 'YYYY-MM-DD')
    ELSE 'Submission date unknown'
    END AS submission,


    CASE
    WHEN polygon IS NOT NULL AND NOT ST_IsEmpty(polygon::geometry)
    THEN ST_AsText(polygon)
    WHEN (polygon IS NULL OR ST_IsEmpty(polygon::geometry))
    AND centroid_coord IS NOT NULL AND ST_IsValid(centroid_coord::geometry) AND NOT ST_IsEmpty(centroid_coord::geometry)
    THEN ST_AsText(centroid_coord)
    ELSE NULL
    END AS polygon, -- put centroid coordinates and polygons into 1 column called 'polygon'

    identifier_akvo AS ecosia_site_id,

    '' AS monitor_check,

    CASE -- Fields can not be empty when uploaded to the entity list of ODK. If so, ODK gives a 'no string' error
    WHEN calc_area > 0
    THEN CAST(calc_area AS text)
    ELSE CAST(0 AS text)
    END AS area_ha,

    CASE -- Fields can not be empty when uploaded to the entity list of ODK. If so, ODK gives a 'no string' error
    WHEN planting_date NOTNULL
    THEN planting_date
    ELSE 'planting date unknown'
    END AS planting_date,

    'planting_site' AS landscape_element,

    CASE -- Fields can not be empty when uploaded to the entity list of ODK. If so, ODK gives a 'no string' error
    WHEN tree_number NOTNULL
    THEN CAST(tree_number AS text)
    WHEN tree_number ISNULL
    THEN CAST(0 AS text)
    END AS tree_number,

    CASE -- Fields can not be empty when uploaded to the entity list of ODK. If so, ODK gives a 'no string' error
    WHEN submitter NOTNULL
    THEN submitter
    ELSE 'submitter unknown'
    END AS user_name_enumerator

    FROM akvo_tree_registration_areas_updated
    WHERE test = 'This is real, valid data'
    OR test = 'n/a'
    OR test IS NULL
    OR test = 'valid_data')

    SELECT * FROM temp_contract_overview;''')

conn.commit()

cur.execute('''ALTER TABLE getodk_entities_upload_table_registrations
ADD COLUMN IF NOT EXISTS uploaded BOOLEAN DEFAULT False;''')

conn.commit()


# IF the table already exists, we need to do an insert. The table needs to be maintainded because we need to know which sites were already uploaded and which not.
cur.execute('''INSERT INTO getodk_entities_upload_table_registrations (
    label,
    country,
    organisation,
    id_planting_site,
    name_id_planting_site,
    geometry,
    contract_number_match_airtable,
    contract_number,
    submission,
    polygon,
    ecosia_site_id,
    monitor_check,
    area_ha,
    planting_date,
    landscape_element,
    tree_number,
    user_name_enumerator,
    uploaded
)
SELECT
    DISTINCT(CONCAT('Organisation: ', LOWER(organisation), ' | Contract number: ', contract_number, ' | Site ID: ', REGEXP_REPLACE(id_planting_site, '[^a-zA-Z0-9 ]', '', 'g'), ' | Name owner: ', name_owner , ' | Ecosia site id: ', identifier_akvo)) AS label,

    CASE
        WHEN country NOTNULL THEN country
        ELSE 'Country unknown'
    END AS country,

    CASE
        WHEN organisation NOTNULL THEN organisation
        ELSE 'organisation_unknown'
    END AS organisation,

    id_planting_site,

    CASE
        WHEN name_owner NOTNULL THEN CONCAT(id_planting_site, ' | ', name_owner)
        WHEN name_owner = '' THEN CONCAT(id_planting_site, ' | owner unknown')
        WHEN name_owner ISNULL THEN CONCAT(id_planting_site, ' | owner unknown')
    END AS name_id_planting_site,

    '' AS geometry,

    CONCAT(
    CASE
        WHEN POSITION('.' IN contract_number::varchar(10)) > 0 THEN
        SUBSTRING(contract_number::varchar(10) FROM 1 FOR POSITION('.' IN contract_number::varchar(10)) - 1)
        ELSE
        contract_number::varchar(10)
    END,'.00') AS contract_number_match_airtable,

    contract_number::varchar(10),

    CASE
        WHEN submission NOTNULL THEN TO_CHAR(submission, 'YYYY-MM-DD')
        ELSE 'Submission date unknown'
    END AS submission,

    CASE
        WHEN polygon IS NOT NULL AND NOT ST_IsEmpty(polygon::geometry)
        THEN ST_AsText(polygon)
        WHEN (polygon IS NULL OR ST_IsEmpty(polygon::geometry))
        AND centroid_coord IS NOT NULL AND ST_IsValid(centroid_coord::geometry) AND NOT ST_IsEmpty(centroid_coord::geometry)
        THEN ST_AsText(centroid_coord)
        ELSE NULL
    END AS polygon,

    identifier_akvo AS ecosia_site_id,

    '' AS monitor_check,

    CASE
        WHEN calc_area > 0 THEN calc_area
        ELSE '0'
    END AS area_ha,

    CASE
        WHEN planting_date NOTNULL THEN planting_date
        ELSE 'planting date unknown'
    END AS planting_date,

    'planting_site' AS landscape_element,

    CASE
        WHEN tree_number NOTNULL THEN CAST(tree_number AS text)
        WHEN tree_number ISNULL THEN CAST(0 AS text)
    END AS tree_number,

    CASE
        WHEN submitter NOTNULL THEN submitter
        ELSE 'submitter unknown'
    END AS user_name_enumerator,

    False AS uploaded

FROM
    akvo_tree_registration_areas_updated
WHERE
NOT EXISTS (
        SELECT 1
        FROM getodk_entities_upload_table_registrations
        WHERE getodk_entities_upload_table_registrations.ecosia_site_id = akvo_tree_registration_areas_updated.identifier_akvo
    )
    AND (test = 'This is real, valid data'
        OR test = 'n/a'
        OR test = 'valid_data'
        OR test IS NULL);''')

conn.commit()

# Create a table for the selection of 40,000 rows to be uploaded in batches
cur.execute('''CREATE TABLE selection_uploads_registrations AS
WITH temporary_uploads AS (SELECT
    ROW_NUMBER()OVER(PARTITION BY label ORDER BY label) AS row_number, --Give duplicates a number higher than 1
    label,
    LOWER(country) AS country,
    LOWER(organisation) AS name_partner,
    id_planting_site,
    name_id_planting_site,
    geometry,
    CAST(contract_number_match_airtable AS TEXT) AS contract_number_match_airtable,
    CAST(contract_number AS TEXT) AS contract_number,
    polygon,
    ecosia_site_id,
    '' AS monitor_check,
    CAST(area_ha AS TEXT) AS area_ha,
    tree_number,
    user_name_enumerator,
    submission AS site_registration_date,
    planting_date,
    landscape_element

    FROM getodk_entities_upload_table_registrations
    WHERE uploaded = False)

    -- LIMIT must be done seperately from the 'uploaded = False' because else LIMIT dominates.
    SELECT * FROM temporary_uploads
    LIMIT 50;''')

conn.commit()

cur.execute('''DELETE FROM selection_uploads_registrations WHERE row_number > 1;''')

conn.commit()

cur.execute('''SELECT polygon, ecosia_site_id FROM selection_uploads_registrations
WHERE polygon IS NOT NULL;''')

conn.commit()

rows_convert = cur.fetchall()


# Reverse the x and y coordinates
def flip(x, y):
    """Flips the x and y coordinate values"""
    return y, x


data_dict = {}
lat_lon_coords = []

# Create a dictionary and appending the polygons to this dictionary
id = [row[1]for row in rows_convert]

geometries = [wkt.loads(row[0]) for row in rows_convert]
for lon_lat_coords in geometries:
    lat_lon_coords.append(transform(flip, lon_lat_coords).wkt)


# Linking the polygons to their identifier
for key in id:
    for value in lat_lon_coords:
        #print('v:', value)
        data_dict[key] = value
        lat_lon_coords.remove(value)
        break


# Update the table with reverse coordinates
for key,value in data_dict.items():
    #print(key,value)
    cur.execute('''UPDATE selection_uploads_registrations
    SET geometry = %s
    WHERE ecosia_site_id = %s''', (value,key))
    conn.commit()


# # Use contract numbers and identifiers to add monitor check value 1 to all sites that need to be monitored.
# list_identifiers = list(tuple_identifiers)
# print('list_identifiers:', list_identifiers)
# list_contracts = list(tuple_contracts)
# print('list_contracts:', list_contracts)
#
# # first set all monitorings checks to zero (reset)
# cur.execute('''UPDATE selection_uploads_registrations
# SET monitor_check = '0';''')
#
# conn.commit()
#
# # Set all sites that need to be monitored to 1
# cur.execute('''UPDATE selection_uploads_registrations
# SET monitor_check = '1'
# WHERE ecosia_site_id = ANY(%s) OR
# contract_number_match_airtable = ANY(%s);''', (list_identifiers, list_contracts))
#
# conn.commit()


# # Set instances to monitoring by giving them a '1' value. This is the filter for ODK Collect to monitor specific sites
# cur.execute('''UPDATE getodk_entities_upload_table_registrations
# SET monitor_check = '1'
# WHERE ecosia_site_id IN %s OR ecosia_site_id IN %s;''', (tuple_contracts, tuple_identifiers))
# conn.commit()

# Remove the WKT format ('POLYGON(( etc))')
cur.execute('''UPDATE selection_uploads_registrations
SET geometry = REPLACE(RTRIM(LTRIM(geometry,'POLYGON (('),'))'),',',';')::varchar(50000)
WHERE geometry LIKE 'POLYGON%';''')
conn.commit()

# Remove the WKT format ('POINT(( etc))')
cur.execute('''UPDATE selection_uploads_registrations
SET geometry = REPLACE(RTRIM(LTRIM(geometry,'POINT (('),'))'),',',';')::varchar(50000)
WHERE geometry LIKE 'POINT%';''')
conn.commit()

# We need to set the column RN to text type because this is the only data type alowed by ODK entities. However, before we can change to text we first need to define it as bigint
cur.execute('''UPDATE selection_uploads_registrations
SET row_number = row_number::bigint;''')
conn.commit()

cur.execute('''ALTER TABLE selection_uploads_registrations ALTER COLUMN row_number TYPE text USING row_number::text;''')

# Set the new_polygon column to string (text) where there is no polygon (NULL values)
cur.execute('''UPDATE selection_uploads_registrations
SET
geometry = '',
polygon = ''
WHERE geometry IS NULL
OR geometry = ''
OR polygon IS NULL
OR polygon = '';''')
conn.commit()

# Set the RN column to string because that is the only type allowed by ODK entitities
cur.execute('''UPDATE selection_uploads_registrations
SET row_number = row_number::text;''')
conn.commit()

# # Select all rows and fetch them all
# cur.execute('''SELECT
#
#     row_number::text,
#     label::text,
#     country::text,
#     name_partner::text,
#     id_planting_site::text,
#     name_id_planting_site::text,
#     geometry::text,
#     CAST(contract_number_match_airtable AS TEXT) AS contract_number_match_airtable,
#     CAST(contract_number AS TEXT) AS contract_number,
#     polygon::text,
#     ecosia_site_id::text,
#     monitor_check::text,
#     CAST(area_ha AS TEXT) AS area_ha,
#     tree_number::text,
#     user_name_enumerator::text,
#     site_registration_date::text,
#     planting_date::text,
#     landscape_element::text
#
#     FROM selection_uploads_registrations;''')
#
# conn.commit()


# Select all rows and fetch them all
cur.execute('''SELECT * FROM selection_uploads_registrations;''')
conn.commit()

rows_dict = cur.fetchall()


# Convert the postgres data into a dictionary and place these dictionaries into a list
columns = []
entities_list = []
entities = {}
for column in cur.description:
    columns.append(column[0].lower())
for row in rows_dict:
    for i in range(len(row)):
        entities[columns[i]] = row[i]
        if isinstance(row[i], str):
            entities[columns[i]] = row[i].strip()
    entities_list.append(entities.copy())
    print('FREEK:', entities_list)


# try:
#     with Client(
#         config_path="/app/tmp/pyodk_config.ini",
#         cache_path="/app/tmp/pyodk_cache.ini",
#     ) as client:
#         print("client open")
#         client.entities.merge(
#             entities_list,
#             entity_list_name="registration_trees",
#             project_id=1,
#             match_keys=["label"],
#             add_new_properties=True,
#             update_matched=True,
#             delete_not_matched=True,
#             source_label_key="label",
#             source_keys=None,
#             create_source=None,
#             source_size=None,
#         )
# except PyODKError as err:
#     print(f"PyODK error occurred: {err}")
# except Exception as err:
#     print(f"Unexpected error occurred: {err}")


#Connect to ODK central server and use the merge command
client = Client(config_path="/app/tmp/pyodk_config.ini", cache_path="/app/tmp/pyodk_cache.ini")

client.open()

print('client open')

client.entities.merge(entities_list, entity_list_name='registration_trees', project_id=1, match_keys=None, add_new_properties=True, update_matched=True, delete_not_matched=True, source_label_key='label', source_keys=None,create_source=None, source_size=None)

client.close()

print('client closed')

cur.execute('''UPDATE getodk_entities_upload_table_registrations
SET uploaded = TRUE
FROM selection_uploads_registrations
WHERE getodk_entities_upload_table_registrations.label = selection_uploads_registrations.label;''')

conn.commit()

print('update database')

#cur.execute('''DROP TABLE selection_uploads_registrations;''')

#conn.commit()

cur.close()
