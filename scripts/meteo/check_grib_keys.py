from pathlib import Path

from eccodes import (
    codes_grib_new_from_file,
    codes_keys_iterator_new,
    codes_keys_iterator_next,
    codes_keys_iterator_get_name,
    codes_keys_iterator_delete,
    codes_release,
)

file_path = Path("data/meteo/ecmwf_sample.grib2")

with file_path.open("rb") as file:
    gid = codes_grib_new_from_file(file)
    iterator = codes_keys_iterator_new(gid)

    try:
        while codes_keys_iterator_next(iterator):
            key = codes_keys_iterator_get_name(iterator)
            print(f"{key}")
    finally:
        codes_keys_iterator_delete(iterator)
        codes_release(gid)