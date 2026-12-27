import pandas as pd
from pathlib import Path

# Define Bronze and Silver locations
bronze_path = Path("data/bronze")
silver_path = Path("data/silver")

# Create Silver folder if it doesn't exist
silver_path.mkdir(parents=True, exist_ok=True)

# Read Bronze datasets
suppliers = pd.read_csv(bronze_path / "supplier.csv")
procurement = pd.read_csv(bronze_path / "procurement.csv")
inventory = pd.read_csv(bronze_path / "inventory.csv")
shipments = pd.read_csv(bronze_path / "shipment.csv")

print("All Bronze datasets loaded successfully!")


# Step 1: Remove duplicate supplier records

print("\nSUPPLIER CLEANING")

print("Rows before cleaning:", len(suppliers))

suppliers_clean = suppliers.drop_duplicates()

print("Rows after cleaning:", len(suppliers_clean))
print("Duplicates removed:", len(suppliers) - len(suppliers_clean))

# Step 2: Handle missing supplier locations

suppliers_clean["location"] = suppliers_clean["location"].fillna("Unknown")

print("\nSUPPLIER LOCATION CHECK")
print("Missing locations:", suppliers_clean["location"].isnull().sum())
print(suppliers_clean["location"].value_counts().tail())

# Step 3: Check missing supplier ratings

print("\nSUPPLIER RATING CHECK")

print("Missing ratings:", suppliers_clean["supplier_rating"].isnull().sum())
print("Available ratings:", suppliers_clean["supplier_rating"].count())

# Step 4: Check invalid supplier ratings

invalid_ratings = suppliers_clean[
    (suppliers_clean["supplier_rating"] < 1) |
    (suppliers_clean["supplier_rating"] > 5)
]

print("\nINVALID SUPPLIER RATINGS")
print("Invalid records:", len(invalid_ratings))
print(invalid_ratings[["supplier_id", "supplier_rating"]])

# Step 5: Replace invalid ratings with missing values

suppliers_clean.loc[
    (suppliers_clean["supplier_rating"] < 1) |
    (suppliers_clean["supplier_rating"] > 5),
    "supplier_rating"
] = pd.NA

print("\nRATING VALIDATION AFTER CLEANING")
print("Missing ratings:", suppliers_clean["supplier_rating"].isnull().sum())

# Final supplier data validation

print("\nFINAL SUPPLIER VALIDATION")

print("Total records:", len(suppliers_clean))
print("Duplicate records:", suppliers_clean.duplicated().sum())
print("Missing locations:", suppliers_clean["location"].isnull().sum())
print("Missing ratings:", suppliers_clean["supplier_rating"].isnull().sum())

print(
    "Invalid ratings:",
    (
        (suppliers_clean["supplier_rating"] < 1) |
        (suppliers_clean["supplier_rating"] > 5)
    ).sum()
)


# Save cleaned supplier data to Silver

suppliers_clean.to_csv(
    silver_path / "supplier.csv",
    index=False
)

print("\nCleaned supplier data saved to Silver successfully!")

# PROCUREMENT DATA CLEANING

print("\nPROCUREMENT CLEANING")

print("Rows before cleaning:", len(procurement))

# Remove exact duplicate records
procurement_clean = procurement.drop_duplicates()

print("Rows after cleaning:", len(procurement_clean))
print("Duplicates removed:", len(procurement) - len(procurement_clean))

# Check missing purchase dates

print("\nPURCHASE DATE CHECK")
print(
    "Missing purchase dates:",
    procurement_clean["purchase_date"].isnull().sum()
)

# Check missing total cost

print("\nTOTAL COST CHECK")
print(
    "Missing total costs:",
    procurement_clean["total_cost"].isnull().sum()
)

# Check invalid procurement quantities

print("\nQUANTITY VALIDATION")

invalid_quantity = procurement_clean[
    procurement_clean["quantity"] <= 0
]

print("Invalid quantity records:", len(invalid_quantity))
print(invalid_quantity)

# Check invalid total costs

print("\nTOTAL COST VALIDATION")

invalid_cost = procurement_clean[
    procurement_clean["total_cost"] <= 0
]

print("Invalid cost records:", len(invalid_cost))
print(invalid_cost)

# Convert purchase_date to datetime

procurement_clean["purchase_date"] = pd.to_datetime(
    procurement_clean["purchase_date"],
    errors="coerce"
)

print("\nPURCHASE DATE DATA TYPE")
print(procurement_clean["purchase_date"].dtype)

print(
    "Missing dates after conversion:",
    procurement_clean["purchase_date"].isnull().sum()
)

print("\nFINAL PROCUREMENT VALIDATION")

print("Total records:", len(procurement_clean))
print("Duplicate records:", procurement_clean.duplicated().sum())
print("Missing purchase dates:", procurement_clean["purchase_date"].isnull().sum())
print("Missing total costs:", procurement_clean["total_cost"].isnull().sum())
print("Invalid quantities:", (procurement_clean["quantity"] <= 0).sum())
print("Invalid costs:", (procurement_clean["total_cost"] <= 0).sum())

# Save cleaned procurement data

procurement_clean.to_csv(
    silver_path / "procurement.csv",
    index=False
)

print("\nCleaned procurement data saved to Silver successfully!")



# INVENTORY DATA CLEANING

print("\nINVENTORY CLEANING")

print("Rows before cleaning:", len(inventory))

# Remove exact duplicate records
inventory_clean = inventory.drop_duplicates()

print("Rows after cleaning:", len(inventory_clean))
print("Duplicates removed:", len(inventory) - len(inventory_clean))

# Check missing inventory values

print("\nINVENTORY MISSING VALUES")

print(inventory_clean.isnull().sum())

# Check negative available quantities

print("\nAVAILABLE QUANTITY VALIDATION")

negative_quantity = inventory_clean[
    inventory_clean["available_quantity"] < 0
]

print("Negative quantity records:", len(negative_quantity))
print(negative_quantity)

# Replace negative available quantities with missing values

inventory_clean.loc[
    inventory_clean["available_quantity"] < 0,
    "available_quantity"
] = pd.NA

print("\nAFTER CLEANING NEGATIVE QUANTITIES")

print(
    "Missing available quantities:",
    inventory_clean["available_quantity"].isnull().sum()
)

# Check reserved quantity greater than available quantity

print("\nRESERVED QUANTITY VALIDATION")

invalid_reserved = inventory_clean[
    inventory_clean["reserved_quantity"] >
    inventory_clean["available_quantity"]
]

print("Invalid reserved records:", len(invalid_reserved))
print(invalid_reserved)

# Replace invalid reserved quantities with missing values

inventory_clean.loc[
    inventory_clean["reserved_quantity"] >
    inventory_clean["available_quantity"],
    "reserved_quantity"
] = pd.NA

print("\nAFTER RESERVED QUANTITY CLEANING")

print(
    "Missing reserved quantities:",
    inventory_clean["reserved_quantity"].isnull().sum()
)

# Convert last_updated to datetime

inventory_clean["last_updated"] = pd.to_datetime(
    inventory_clean["last_updated"],
    errors="coerce"
)

print("\nLAST UPDATED DATA TYPE")
print(inventory_clean["last_updated"].dtype)

print(
    "Missing update dates:",
    inventory_clean["last_updated"].isnull().sum()
)

print("\nFINAL INVENTORY VALIDATION")

print("Total records:", len(inventory_clean))
print("Duplicate records:", inventory_clean.duplicated().sum())

print("Missing available quantity:",
      inventory_clean["available_quantity"].isnull().sum())

print("Missing reserved quantity:",
      inventory_clean["reserved_quantity"].isnull().sum())

print("Missing update dates:",
      inventory_clean["last_updated"].isnull().sum())

print("Negative available quantities:",
      (inventory_clean["available_quantity"] < 0).sum())

print("Negative reserved quantities:",
      (inventory_clean["reserved_quantity"] < 0).sum())

# Save cleaned inventory data

inventory_clean.to_csv(
    silver_path / "inventory.csv",
    index=False
)

print("\nCleaned inventory data saved to Silver successfully!")




# SHIPMENT DATA CLEANING

print("\nSHIPMENT CLEANING")

print("Rows before cleaning:", len(shipments))

# Remove exact duplicate records
shipments_clean = shipments.drop_duplicates()

print("Rows after cleaning:", len(shipments_clean))
print("Duplicates removed:", len(shipments) - len(shipments_clean))

# Check missing shipment values

print("\nSHIPMENT MISSING VALUES")
print(shipments_clean.isnull().sum())

# Check shipment status values

print("\nSHIPMENT STATUS CHECK")

print(shipments_clean["shipment_status"].value_counts(dropna=False))

# Check invalid expected delivery dates

print("\nEXPECTED DELIVERY DATE VALIDATION")

shipments_clean["shipment_date"] = pd.to_datetime(
    shipments_clean["shipment_date"],
    errors="coerce"
)

shipments_clean["expected_delivery_date"] = pd.to_datetime(
    shipments_clean["expected_delivery_date"],
    errors="coerce"
)

invalid_expected_dates = shipments_clean[
    shipments_clean["expected_delivery_date"] <
    shipments_clean["shipment_date"]
]

print("Invalid expected delivery dates:", len(invalid_expected_dates))
print(invalid_expected_dates)

# Replace invalid expected delivery dates with NaT

shipments_clean.loc[
    shipments_clean["expected_delivery_date"] <
    shipments_clean["shipment_date"],
    "expected_delivery_date"
] = pd.NaT

print("\nAFTER EXPECTED DATE CLEANING")

print(
    "Missing expected delivery dates:",
    shipments_clean["expected_delivery_date"].isnull().sum()
)

# Convert actual delivery date to datetime

shipments_clean["actual_delivery_date"] = pd.to_datetime(
    shipments_clean["actual_delivery_date"],
    errors="coerce"
)

print("\nACTUAL DELIVERY DATE DATA TYPE")
print(shipments_clean["actual_delivery_date"].dtype)

print(
    "Missing actual delivery dates:",
    shipments_clean["actual_delivery_date"].isnull().sum()
)

print("\nSHIPMENT DATE DATA TYPES")

print(shipments_clean[
    ["shipment_date", "expected_delivery_date", "actual_delivery_date"]
].dtypes)

# Check invalid actual delivery dates

print("\nACTUAL DELIVERY DATE VALIDATION")

invalid_actual_dates = shipments_clean[
    shipments_clean["actual_delivery_date"] <
    shipments_clean["shipment_date"]
]

print("Invalid actual delivery dates:", len(invalid_actual_dates))
print(invalid_actual_dates)

# Handle missing shipment statuses

shipments_clean["shipment_status"] = (
    shipments_clean["shipment_status"].fillna("Unknown")
)

print("\nAFTER STATUS CLEANING")

print(shipments_clean["shipment_status"].value_counts())

print("\nFINAL SHIPMENT VALIDATION")

print("Total records:", len(shipments_clean))
print("Duplicate records:", shipments_clean.duplicated().sum())

print("Missing expected delivery dates:",
      shipments_clean["expected_delivery_date"].isnull().sum())

print("Missing actual delivery dates:",
      shipments_clean["actual_delivery_date"].isnull().sum())

print("Missing shipment statuses:",
      shipments_clean["shipment_status"].isnull().sum())

print("Invalid expected dates:",
      (shipments_clean["expected_delivery_date"] <
       shipments_clean["shipment_date"]).sum())

print("Invalid actual dates:",
      (shipments_clean["actual_delivery_date"] <
       shipments_clean["shipment_date"]).sum())

# Save cleaned shipment data

shipments_clean.to_csv(
    silver_path / "shipment.csv",
    index=False
)

print("\nCleaned shipment data saved to Silver successfully!")

# FINAL SILVER LAYER VERIFICATION

print("\nFINAL SILVER LAYER VERIFICATION")

silver_files = [
    "supplier.csv",
    "procurement.csv",
    "inventory.csv",
    "shipment.csv"
]

for file in silver_files:
    df = pd.read_csv(silver_path / file)

    print(f"\nDataset: {file}")
    print("Total records:", len(df))
    print("Duplicate records:", df.duplicated().sum())
    print("Columns:", len(df.columns))

print("\nAll Silver datasets verified successfully!")