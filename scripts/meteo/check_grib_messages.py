from pathlib import Path

from eccodes import (
    codes_grib_new_from_file,
    codes_get,
    codes_release,
)

file_path = Path("data/meteo/ecmwf_extended.grib2")

keys = [
    "shortName",
    "name",
    "units",
    "typeOfLevel",
    "level",
    "dataDate",
    "dataTime",
    "stepRange",
    "stepType",
    "gridType",
    "Ni",
    "Nj",
    "numberOfPoints",
    "startStep",
    "endStep",
    "stepUnits",
]

message_count = 0

with file_path.open("rb") as file:
    while True:
        gid = codes_grib_new_from_file(file)

        if gid is None:
            break

        message_count += 1

        try:
            print(f"\nMessage {message_count}")

            for key in keys:
                print(f"  {key}: {codes_get(gid, key)}")

        finally:
            codes_release(gid)

print(f"\nTotal messages: {message_count}")