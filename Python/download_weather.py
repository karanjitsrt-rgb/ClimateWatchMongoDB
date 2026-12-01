import requests
import pandas as pd
from datetime import date, timedelta
from pathlib import Path

# Open-Meteo historical weather API
url = "https://archive-api.open-meteo.com/v1/archive"

# Historical data can have a short reporting delay
end_date = date.today() - timedelta(days=7)

params = {
    "latitude": 31.3260,
    "longitude": 75.5762,

    "start_date": "2026-01-01",
    "end_date": end_date.isoformat(),

    "daily": [
        "temperature_2m_max",
        "temperature_2m_min",
        "precipitation_sum",
        "wind_speed_10m_max"
    ],

    "timezone": "Asia/Kolkata"
}

# Send API request
response = requests.get(url, params=params, timeout=30)
response.raise_for_status()

# Convert API response into JSON
data = response.json()

# Create Pandas DataFrame
df = pd.DataFrame(data["daily"])

# Save CSV inside the project's data folder
project_root = Path(__file__).resolve().parents[1]

output_file = project_root / "data" / "weather.csv"
output_file.parent.mkdir(parents=True, exist_ok=True)

df.to_csv(output_file, index=False)

# Display results
print(df.head())
print("Total records:", len(df))
print("CSV saved to:", output_file)
