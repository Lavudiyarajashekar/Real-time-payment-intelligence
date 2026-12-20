import json
import random
from pathlib import Path


NUM_MERCHANTS = 250

OUTPUT_PATH = Path("data/merchants/merchants.json")

MERCHANT_CATEGORIES = [
    ("GROCERY", 20),
    ("RESTAURANT", 20),
    ("RETAIL", 15),
    ("GAS_STATION", 10),
    ("TRAVEL", 5),
    ("ELECTRONICS", 8),
    ("ENTERTAINMENT", 7),
    ("HEALTHCARE", 5),
    ("ONLINE_MARKETPLACE", 10),
]

LOCATIONS = [
    ("Dallas", "TX", 32.7767, -96.7970),
    ("Austin", "TX", 30.2672, -97.7431),
    ("Houston", "TX", 29.7604, -95.3698),
    ("Chicago", "IL", 41.8781, -87.6298),
    ("New York", "NY", 40.7128, -74.0060),
    ("San Francisco", "CA", 37.7749, -122.4194),
    ("Seattle", "WA", 47.6062, -122.3321),
    ("Atlanta", "GA", 33.7490, -84.3880),
]


def generate_merchant(index: int) -> dict:
    city, state, latitude, longitude = random.choice(LOCATIONS)

    category_names = [item[0] for item in MERCHANT_CATEGORIES]
    category_weights = [item[1] for item in MERCHANT_CATEGORIES]

    category = random.choices(
        category_names,
        weights=category_weights,
        k=1
    )[0]

    return {
        "merchant_id": f"M{index:04d}",
        "merchant_name": f"Merchant_{index:04d}",
        "merchant_category": category,
        "city": city,
        "state": state,
        "latitude": latitude,
        "longitude": longitude,
        "merchant_risk_level": random.choices(
            ["LOW", "MEDIUM", "HIGH"],
            weights=[85, 12, 3],
            k=1
        )[0]
    }


def main():
    random.seed(99)

    merchants = [
        generate_merchant(i)
        for i in range(1, NUM_MERCHANTS + 1)
    ]

    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)

    with OUTPUT_PATH.open("w") as file:
        json.dump(merchants, file, indent=2)

    print(f"Generated {len(merchants)} merchants")
    print(f"Saved to {OUTPUT_PATH}")


if __name__ == "__main__":
    main()