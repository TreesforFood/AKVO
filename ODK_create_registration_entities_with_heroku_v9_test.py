from shapely import wkt
from shapely import wkb
from shapely.ops import transform
from shapely.geometry import shape
from shapely.geometry import Point
import psycopg2.extras
from pyodk.client import Client
import pandas as pd
import requests
import psycopg2
from sqlalchemy import create_engine
import requests
import os
import gc
import csv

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

# # Drop the latests upload table
# cur.execute('''DROP TABLE IF EXISTS getodk_entities_upload_table_registrations;''')
# conn.commit()


###################################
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

print(tuple_identifiers)
count_contracts = 0
for contracts in tuple_contracts:
    count_contracts += 1
    print(count_contracts, contracts)

###################################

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
    END,
    '.00'
    ) AS contract_number_match_airtable,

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
    THEN calc_area
    ELSE '0'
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
    OR test = '')

    SELECT * FROM temp_contract_overview;''')

conn.commit()

cur.execute('''ALTER TABLE getodk_entities_upload_table_registrations
ADD COLUMN IF NOT EXISTS uploaded BOOLEAN;''')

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
        END,
        '.00'
    ) AS contract_number_match_airtable,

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

    False as uploaded

FROM
    akvo_tree_registration_areas_updated
WHERE
    test = 'This is real, valid data'
    OR test = ''
    AND NOT EXISTS (
        SELECT 1
        FROM getodk_entities_upload_table_registrations
        WHERE ecosia_site_id = akvo_tree_registration_areas_updated.identifier_akvo
    );''')

conn.commit()

# Create a table for the selection of 40,000 rows to be uploaded in batches
cur.execute('''CREATE TEMPORARY TABLE selection_uploads_registrations AS
WITH temporary_uploads AS (SELECT
    ROW_NUMBER()OVER(PARTITION BY label ORDER BY label) AS row_number, --Give duplicates a number higher than 1
    label,
    LOWER(country) AS country,
    LOWER(organisation) AS name_partner,
    id_planting_site,
    name_id_planting_site,
    geometry,
    contract_number,
    polygon,
    ecosia_site_id,
    monitor_check,
    CAST(area_ha AS TEXT) AS area_ha,
    tree_number,
    user_name_enumerator,
    submission AS site_registration_date,
    planting_date,
    landscape_element,
    uploaded

    FROM getodk_entities_upload_table_registrations
    WHERE uploaded = False
    LIMIT 40000)

    SELECT * FROM temporary_uploads;''')

conn.commit()

cur.execute('''DELETE FROM selection_uploads_registrations WHERE row_number > 1;''')

conn.commit()



# 3. Define the flip function
def flip(x, y):
    """Flips the x and y coordinate values"""
    return y, x


# --- One-time DDL operations (run once, not in loop) ---
cur.execute('''
    ALTER TABLE selection_uploads_registrations
    ALTER COLUMN row_number TYPE text USING row_number::text;
''')
conn.commit()

cur.execute('''
    UPDATE selection_uploads_registrations
    SET geometry = ''
    WHERE geometry IS NULL OR geometry = '';
''')
conn.commit()


#batch_size = 40000


# Connect to the Postgresql database on Heroku
conn = psycopg2.connect(os.environ["DATABASE_URL"], sslmode='require')

while True:
    # Declare a unique NAME for the cursor to force PostgreSQL to make it a Server-Side Cursor
    # This keeps row data on the database server rather than caching it all in your Python RAM
        cur.execute('''
            SELECT polygon, ecosia_site_id
            FROM selection_uploads_registrations
            WHERE polygon IS NOT NULL
            AND name_partner IS NOT NULL
            AND contract_number IS NOT NULL
            AND ecosia_site_id IS NOT NULL
            AND (monitor_check IS NULL OR monitor_check != '1');''')

        rows = cur.fetchall()

        id_list = []
        lat_lon_coords = []

        for pol, ecosia_id in rows:

            try:

                if pol is None:
                    raise ValueError(f"Polygon is None for ecosia_id={ecosia_id}")

                geometries = wkt.loads(pol)

                #for lon_lat in geometries:
                lat_lon_coords.append((transform(flip, geometries).wkt, ecosia_id))
                id_list.append(ecosia_id)

                print('See length tuples: ', len(lat_lon_coords))


            except ValueError as ve:
                print(f"Null polygon skipped for ecosia_id={ecosia_id}: {ve}")
                continue
            except Exception as e:
                print(f"Error transforming polygon for ecosia_id={ecosia_id}: {e}")
                continue

        # CURSOR 2: Standard unnamed cursor for bulk writing data IN
        if lat_lon_coords:

            with conn.cursor() as write_cur:
            # --- Batch UPDATE using executemany ---
                id_list = [item[1] for item in lat_lon_coords]
                print('id_list: ', id_list)

                write_cur.execute('''
                    UPDATE selection_uploads_registrations
                    SET geometry = %s
                    WHERE ecosia_site_id = %s
                ''', lat_lon_coords)


                write_cur.execute('''
                UPDATE selection_uploads_registrations
                SET geometry = REPLACE(RTRIM(LTRIM(geometry,'POLYGON (('),'))'),',',';')::varchar(50000)
                WHERE geometry LIKE 'POLYGON%%' AND ecosia_site_id = ANY(%s)''', (id_list,))

                conn.commit()


                write_cur.execute('''
                UPDATE selection_uploads_registrations
                SET geometry = REPLACE(RTRIM(LTRIM(geometry,'POINT (('),'))'),',',';')::varchar(50000)
                WHERE geometry LIKE 'POINT%%' AND ecosia_site_id = ANY(%s)''', (id_list,))
                #AND ecosia_site_id = ANY(%s)''', (tuple(id_list),))

                conn.commit()

            # Set instances to monitoring by giving them a '1' value. This is the filter for ODK Collect to monitor specific sites
                write_cur.execute('''UPDATE selection_uploads_registrations
                SET monitor_check = '1'
                WHERE ecosia_site_id IN %s OR ecosia_site_id IN %s;''', (tuple_contracts, tuple_identifiers))

                conn.commit()

                #id_list = [item[1] for item in lat_lon_coords]

                placeholders = ','.join(['%s'] * len(id_list))
                query = '''SELECT * FROM selection_uploads_registrations
                WHERE ecosia_site_id IN ({})'''.format(placeholders)

                write_cur.execute(query, id_list)

                conn.commit()

                # # Fetch the results
                # rows = cur.fetchall()

                # # Define the CSV file path
                # csv_file_path = '/Users/edmond/Downloads/output_results.csv'
                #
                # # Write the results to a CSV file
                # with open(csv_file_path, mode='w', newline='', encoding='utf-8') as file:
                #     writer = csv.writer(file)
                #
                #     # Write the header (column names)
                #     writer.writerow([desc[0] for desc in write_cur.description])
                #
                #     # Write the data rows
                #     writer.writerows(rows)
                #
                # print(f"Results written to {csv_file_path}")



                rows_dict = write_cur.fetchall()


                # Convert the postgres data into a dictionary and place these dictionaries into a list

                columns = []
                entities_list = []
                #entities = {}

                for column in write_cur.description:
                    print('Column: ', column)
                    columns.append(column[0].lower())
                for row in rows_dict:
                    entities = {}
                    for i in range(len(row)):
                        entities[columns[i]] = row[i]
                        count += 1
                        print("COUNT: ", count)
                        if isinstance(row[i], str):
                            entities[columns[i]] = row[i].strip()
                    entities_list.append(entities.copy())
                    for print_id in entities_list:
                        print('ENTITY LIST:', print_id[0])


                # --- Merge into ODK Central ---

                client = None

                try:
                    client = Client(
                        config_path="/app/tmp/pyodk_config.ini",
                        cache_path="/app/tmp/pyodk_cache.ini"
                    )

                    client.open()

                    client.entities.merge(entities_list, entity_list_name='registration_trees', project_id=1, match_keys=['ecosia_site_id'], add_new_properties=True, update_matched=True, delete_not_matched=False, source_label_key='label', source_keys=None,create_source=None, source_size=None)

                    client.close()

                    print(f"Last batch of ({batch_size}) instances at offset {offset} processed.")

                    entities_list = []

                except Exception as e:
                    print(f"ODK merge failed for batch at offset {offset}: {e}")
                    # Optionally: implement retry logic here


                finally:
                    if client is not None:
                        client.close()  # <-- Always close if it was created


                    # --- CRITICAL: Free all memory before next iteration ---
                entities_list.clear()
                #rows_dict.clear() if isinstance(rows_dict, list) else None
                rows_dict = []
                id_list.clear()
                lat_lon_coords.clear()
                #del entities_list, rows_dict, lat_lon_coords, id_list

                # 2. Force Python to immediately release this memory back to the OS
                gc.collect()

                #offset += batch_size
                #print('Next offset: ', offset)

                cur.close()
                #conn.close()


cur.execute('''UPDATE getodk_entities_upload_table_registrations
SET uploaded = TRUE
FROM selection_uploads_registrations
WHERE selection_uploads_registrations.label = getodk_entities_upload_table_registrations.label;''')

conn.commit()

cur.execute('''DROP TABLE selection_uploads_registrations;''')

conn.commit()

# Close connection ONLY when the while loop breaks or crashes entirely
conn.close()
print("Database connection successfully closed.")
