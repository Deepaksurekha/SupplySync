import pandas as pd
from pathlib import Path

# Define source and Bronze locations
source_path = Path("data/source")
bronze_path = Path("data/bronze")

# Create Bronze folder if it doesn't exist
bronze_path.mkdir(parents=True, exist_ok=True)

# List of source files
files = [
    "supplier.csv",
    "procurement.csv",
    "inventory.csv",
    "shipment.csv"
]

# Read and store each source file in Bronze
for file in files:

    source_file = source_path / file
    bronze_file = bronze_path / file

    df = pd.read_csv(source_file)

    df.to_csv(bronze_file, index=False)

    print(f"{file} successfully stored in Bronze")

    # Verify source and Bronze record counts

for file in files:

    source_df = pd.read_csv(source_path / file)
    bronze_df = pd.read_csv(bronze_path / file)

    print(f"\n{file}")
    print("Source rows:", len(source_df))
    print("Bronze rows:", len(bronze_df))

    if len(source_df) == len(bronze_df):
        print("Status: MATCHED")
    else:
        print("Status: NOT MATCHED")