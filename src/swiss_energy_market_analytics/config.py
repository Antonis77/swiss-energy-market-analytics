import os

from dotenv import load_dotenv

load_dotenv()

ENTSOE_API_TOKEN = os.getenv("ENTSOE_API_TOKEN")
ENTSOE_BASE_URL = os.getenv(
    "ENTSOE_BASE_URL",
    "https://web-api.tp.entsoe.eu/api",
)

if not ENTSOE_API_TOKEN:
    raise ValueError("ENTSOE_API_TOKEN is not configured")