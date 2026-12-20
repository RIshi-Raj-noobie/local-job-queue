from __future__ import annotations

import csv
import random
import urllib.error
import urllib.request
from pathlib import Path

RAW_DIR = Path(__file__).resolve().parent.parent / "data" / "raw"

PUBLIC_DATASETS: list[tuple[str, str]] = [
    (
        "district_rainfall_india.csv",
        "https://raw.githubusercontent.com/datameet/indian_village_boundaries/master/docs/sample.csv",
    ),
    (
        "air_quality_india.csv",
        "https://data.gov.in/sites/default/files/datafile/air_quality_index_sample.csv",
    ),
]

STATES = [
    "Maharashtra",
    "Karnataka",
    "Tamil Nadu",
    "Gujarat",
    "Rajasthan",
    "Uttar Pradesh",
    "West Bengal",
    "Kerala",
    "Telangana",
    "Delhi",
]

CITIES = {
    "Maharashtra": ["Mumbai", "Pune", "Nagpur"],
    "Karnataka": ["Bengaluru", "Mysuru", "Hubballi"],
    "Tamil Nadu": ["Chennai", "Coimbatore", "Madurai"],
    "Gujarat": ["Ahmedabad", "Surat", "Vadodara"],
    "Rajasthan": ["Jaipur", "Udaipur", "Jodhpur"],
    "Uttar Pradesh": ["Lucknow", "Kanpur", "Varanasi"],
    "West Bengal": ["Kolkata", "Howrah", "Siliguri"],
    "Kerala": ["Kochi", "Thiruvananthapuram", "Kozhikode"],
    "Telangana": ["Hyderabad", "Warangal", "Nizamabad"],
    "Delhi": ["New Delhi", "Dwarka", "Rohini"],
}

POLLUTANTS = ["PM2.5", "PM10", "NO2", "SO2", "CO", "O3"]
CROPS = ["Rice", "Wheat", "Cotton", "Sugarcane", "Maize", "Pulses"]
SEASONS = ["Kharif", "Rabi", "Zaid", "Whole Year"]


def _download_file(url: str, dest: Path, timeout: int = 8) -> bool:
    req = urllib.request.Request(
        url,
        headers={"User-Agent": "local-job-queue-data-prep/1.0"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            if resp.status != 200:
                return False
            data = resp.read()
            if not data or b"<html" in data[:512].lower():
                return False
            dest.write_bytes(data)
            return True
    except (urllib.error.URLError, TimeoutError, OSError):
        return False


def _generate_air_quality_csv(dest: Path, rows: int = 200, seed: int = 42) -> None:
    rng = random.Random(seed)
    headers = ["State Name", "  City  ", "Pollutant ID", "Min_Value", "Max-Value", "Avg Value", "Recorded Date"]
    generated_rows: list[list[str]] = []

    for i in range(rows):
        state = rng.choice(STATES)
        city = rng.choice(CITIES[state])
        pollutant = rng.choice(POLLUTANTS)
        min_val = round(rng.uniform(5.0, 60.0), 1)
        max_val = round(min_val + rng.uniform(10.0, 180.0), 1)
        avg_val = round((min_val + max_val) / 2, 1)
        month = rng.randint(1, 12)
        day = rng.randint(1, 28)

        row = [
            state if i % 11 != 0 else f"  {state.lower()} ",
            city if i % 13 != 0 else "",
            pollutant,
            str(min_val) if i % 9 != 0 else "",
            str(max_val),
            str(avg_val) if i % 17 != 0 else "",
            f"2025-{month:02d}-{day:02d}",
        ]
        generated_rows.append(row)

    # Inject duplicate rows and blank rows to exercise cleaning logic.
    generated_rows.extend(generated_rows[:12])
    generated_rows.extend([["", "", "", "", "", "", ""]] * 4)

    with dest.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(headers)
        writer.writerows(generated_rows)


def _generate_crop_production_csv(dest: Path, rows: int = 200, seed: int = 99) -> None:
    rng = random.Random(seed)
    headers = ["State_Name", "District Name", "Crop Year", "SEASON", "Crop", "Area (Hectares)", "Production_Tonnes"]
    generated_rows: list[list[str]] = []

    for i in range(rows):
        state = rng.choice(STATES)
        district = rng.choice(CITIES[state])
        year = rng.randint(2015, 2024)
        season = rng.choice(SEASONS)
        crop = rng.choice(CROPS)
        area = round(rng.uniform(100.0, 50000.0), 2)
        production = round(area * rng.uniform(0.5, 4.5), 2)

        row = [
            state,
            district if i % 10 != 0 else f" {district.upper()} ",
            str(year),
            season if i % 15 != 0 else "",
            crop,
            str(area) if i % 8 != 0 else "",
            str(production) if i % 12 != 0 else "",
        ]
        generated_rows.append(row)

    generated_rows.extend(generated_rows[:15])
    generated_rows.extend([["", "", "", "", "", "", ""]] * 3)

    with dest.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(headers)
        writer.writerows(generated_rows)


def prepare_data(raw_dir: Path = RAW_DIR) -> list[Path]:
    raw_dir.mkdir(parents=True, exist_ok=True)
    existing = sorted(raw_dir.glob("*.csv"))
    if existing:
        print(f"Found {len(existing)} existing CSV file(s) in {raw_dir}:")
        for path in existing:
            print(f"  - {path.name}")
        return existing

    for filename, url in PUBLIC_DATASETS:
        dest = raw_dir / filename
        print(f"Attempting download: {url}")
        if _download_file(url, dest):
            print(f"  Downloaded {dest.name}")
        else:
            print(f"  Unreachable or invalid response; generating fallback CSV for {dest.name}")

    aq_path = raw_dir / "air_quality_india.csv"
    if not aq_path.exists():
        _generate_air_quality_csv(aq_path)
        print(f"  Generated {aq_path.name}")

    crop_path = raw_dir / "crop_production_india.csv"
    if not crop_path.exists():
        _generate_crop_production_csv(crop_path)
        print(f"  Generated {crop_path.name}")

    files = sorted(raw_dir.glob("*.csv"))
    print(f"Prepared {len(files)} CSV file(s) in {raw_dir}")
    return files


if __name__ == "__main__":
    prepare_data()
