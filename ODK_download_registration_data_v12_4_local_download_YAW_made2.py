#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["pyodk", "pandas"]
# ///

from pathlib import Path
from tempfile import gettempdir
from urllib.parse import quote
from zipfile import ZipFile

import pandas as pd
from pyodk.client import Client


def load_submissions(project_id, form_id, overwrite):
    form_path = quote(form_id, safe="")
    output = Path(gettempdir()) / f"odk-{project_id}-{form_path}.zip"

    if overwrite or not output.exists():
        print(f"Downloading {form_id}...")

        with Client(config_path="pyodk_config.toml") as client:
            response = client.get(
                f"projects/{project_id}/forms/{form_path}/submissions.csv.zip",
                params={
                    "attachments": "false",
                    "groupPaths": "false",
                },
            )
            response.raise_for_status()
            output.write_bytes(response.content)
    else:
        print(f"Using cached {output}")

    tables = {}

    with ZipFile(output) as archive:
        for name in archive.namelist():
            if name.endswith(".csv"):
                with archive.open(name) as f:
                    tables[Path(name).stem] = pd.read_csv(f, dtype=str)

    return tables


def extract_tree_species(tables):
    species = tables["planting_site_reporting-repeat_registration_nr_species"]

    result = species[
        [
            "PARENT_KEY",
            "calculate_species_position",
            "nr_trees_per_species_registered",
        ]
    ].rename(columns={
        "PARENT_KEY": "submissionid_odk",
        "calculate_species_position": "species_name_latin",
        "nr_trees_per_species_registered": "nr_trees_per_species",
    })

    names = result["species_name_latin"]

    result["iucn_code"] = names.where(names.str.len() <= 3, names.str[-3:])
    result["native_exotic"] = names.where(names.str.len() <= 4, names.str[-3])

    return result[
        [
            "submissionid_odk",
            "species_name_latin",
            "iucn_code",
            "native_exotic",
            "nr_trees_per_species",
        ]
    ]


def main():
    tables = load_submissions(
        project_id=1,
        form_id="planting_site_reporting",
        overwrite=False,
    )

    # debug
    # for name, df in tables.items():
    #     print(f"{name}: {len(df):,} rows × {len(df.columns)} columns")

    species = extract_tree_species(tables)
    print(f"\n{len(species):,} tree species extracted. Showing the first 10...\n")
    print(species.head(10).to_string(index=False))


if __name__ == "__main__":
    main()