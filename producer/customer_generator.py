import json
import random
from pathlib import Path


NUM_CUSTOMERS = 1000

OUTPUT_PATH = Path("data/customers/customers.json")

CITIES = [
    ("Dallas", "TX", 32.7767, -96.7970),
    ("Austin", "TX", 30.2672, -97.7431),
    ("Houston", "TX", 29.7604, -95.3698),
    ("Chicago", "IL", 41.8781, -87.6298),
    ("New York", "NY", 40.7128, -74.0060),
    ("San Francisco", "CA", 37.7749, -122.4194),
    ("Seattle", "WA", 47.6062, -122.3321),
    ("Atlanta", "GA", 33.7490, -84.3880),
]

CUSTOMER_SEGMENTS = [
    "STANDARD",
    "PREMIUM",
    "HIGH_NET_WORTH",
]

RISK_LEVELS = [
    "LOW",
    "MEDIUM",
    "HIGH",
]


def generate_customer(index: int) -> dict:
    city, state, latitude, longitude = random.choice(CITIES)

    return {
        "customer_id": f"C{index:05d}",
        "home_city": city,
        "home_state": state,
        "home_latitude": latitude,
        "home_longitude": longitude,
        "segment": random.choices(
            CUSTOMER_SEGMENTS,
            weights=[70, 25, 5],
            k=1
        )[0],
        "risk_level": random.choices(
            RISK_LEVELS,
            weights=[80, 15, 5],
            k=1
        )[0],
        "account_age_days": random.randint(30, 5000),
    }


def main():
    random.seed(42)

    customers = [
        generate_customer(i)
        for i in range(1, NUM_CUSTOMERS + 1)
    ]

    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)

    with OUTPUT_PATH.open("w") as file:
        json.dump(customers, file, indent=2)

    print(f"Generated {len(customers)} customers")
    print(f"Saved to {OUTPUT_PATH}")


if __name__ == "__main__":
    main()