"""Extract the TRIE neighborhoods table from the Taskforce on Racial Inclusion & Equity's 2020 recap report into seeds/.

Reads the report's text layer with pdftotext (poppler). scripts/download.py downloads the PDF:

    python scripts/extract_trie.py data/sources/trie_recap_2020.pdf

Writes two seeds:
- trie_neighborhoods.csv: the 33 neighborhoods, with borough and name as printed
- trie_neighborhood_modzctas.csv: each neighborhood's ZIP codes (modZCTAs), one row per pair
"""

import csv
import re
import subprocess
import sys
from collections import Counter
from pathlib import Path

SEEDS_DIR = Path(__file__).parent.parent / "seeds"

# Two rows of the table wrap their name or ZIP codes onto lines around the row's number, so the table is typed here
# and checked against the text below. Names are as printed, including "Williambridge".
NEIGHBORHOODS = [
    ("Manhattan", "Lower East Side and Chinatown", "10002 10003 10009 10013"),
    (
        "Manhattan",
        "Morningside Heights and Hamilton Heights",
        "10025 10027 10031 10032",
    ),
    ("Manhattan", "Central Harlem", "10026 10027 10030 10037 10039"),
    ("Manhattan", "East Harlem", "10029 10035"),
    ("Manhattan", "Washington Heights and Inwood", "10032 10033 10034 10040"),
    ("Bronx", "Mott Haven and Melrose", "10451 10454 10455 10456"),
    ("Bronx", "Hunts Point and Longwood", "10455 10459 10474"),
    ("Bronx", "Morrisania and Crotona", "10456 10459 10460"),
    ("Bronx", "Highbridge and Concourse", "10452"),
    ("Bronx", "Fordham and University Heights", "10453 10458"),
    ("Bronx", "Belmont and East Tremont", "10457 10458"),
    ("Bronx", "Kingsbridge", "10463 10468"),
    ("Bronx", "Parkchester and Soundview", "10472 10473"),
    ("Bronx", "Williambridge and Baychester, Edenwald", "10466 10467 10468"),
    ("Brooklyn", "Bedford Stuyvesant", "11205 11206 11216 11221 11233 11238"),
    ("Brooklyn", "Bushwick", "11206 11207 11221 11237"),
    ("Brooklyn", "East New York and Starrett City", "11207 11208 11239"),
    ("Brooklyn", "Sunset Park", "11220 11232"),
    ("Brooklyn", "Coney Island", "11224 11235"),
    ("Brooklyn", "Flatbush and Midwood", "11226"),
    ("Brooklyn", "Brownsville", "11212 11233"),
    ("Brooklyn", "East Flatbush", "11203 11226"),
    ("Brooklyn", "Flatlands and Canarsie", "11236"),
    ("Queens", "Queensbridge and Astoria", "11101"),
    ("Queens", "Jackson Heights", "11368 11369"),
    ("Queens", "Elmhurst and Corona", "11368"),
    ("Queens", "Briarwood, Flushing South", "11435"),
    ("Queens", "Kew Gardens and Woodhaven", "11419 11421"),
    ("Queens", "Woodhaven, Richmond Hill, South Ozone Park", "11419 11420"),
    ("Queens", "Jamaica and Hollis", "11412 11423 11432 11433 11434 11435 11436"),
    ("Queens", "Queens Village", "11429"),
    ("Queens", "Rockaway and Broad Channel", "11691 11692 11693 11694"),
    (
        "Staten Island",
        "St. George, Stapleton, Port Richmond",
        "10301 10303 10304 10310",
    ),
]


def check(text: str) -> None:
    """Every ZIP code in the table appears as often as it's typed, and every name's words are there."""
    start = text.index("ZIP Codes (modZCTAs)")
    table = text[start : text.index("How TRIE Works", start)]
    printed = Counter(re.findall(r"\b\d{5}\b", table))
    typed = Counter(z for _, _, zips in NEIGHBORHOODS for z in zips.split())
    assert printed == typed, (printed - typed, typed - printed)
    words = set(re.findall(r"[\w.]+", table))
    for borough, name, _ in NEIGHBORHOODS:
        missing = set(re.findall(r"[\w.]+", f"{borough} {name}")) - words
        assert not missing, (name, missing)
    assert len(NEIGHBORHOODS) == 33


def main(pdf: Path) -> None:
    text = subprocess.run(
        ["pdftotext", "-layout", str(pdf), "-"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    check(text)
    seeds = {
        "trie_neighborhoods.csv": [
            {"trie_neighborhood_id": i, "borough": borough, "neighborhood": name}
            for i, (borough, name, _) in enumerate(NEIGHBORHOODS, start=1)
        ],
        "trie_neighborhood_modzctas.csv": [
            {"trie_neighborhood_id": i, "modzcta": z}
            for i, (_, _, zips) in enumerate(NEIGHBORHOODS, start=1)
            for z in zips.split()
        ],
    }
    for filename, rows in seeds.items():
        with open(SEEDS_DIR / filename, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
        print(f"wrote {len(rows)} rows to seeds/{filename}")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
