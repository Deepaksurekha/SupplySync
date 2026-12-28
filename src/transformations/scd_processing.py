import pandas as pd
from pathlib import Path

# Load Silver Supplier data
silver_path = Path("data/silver")

supplier = pd.read_csv(silver_path / "supplier.csv")

# Create a working copy
supplier_scd = supplier.copy()

print("Original Supplier Details:")
print(supplier_scd[supplier_scd["supplier_id"] == "SUP00001"])



# SCD Type 1 - Update supplier location
supplier_id = "SUP00001"

supplier_scd.loc[
    supplier_scd["supplier_id"] == supplier_id,
    "location"
] = "Mumbai, Maharashtra"

print("\nUpdated Supplier Details:")
print(supplier_scd[supplier_scd["supplier_id"] == supplier_id])

# Verify updated location
updated_location = supplier_scd.loc[
    supplier_scd["supplier_id"] == supplier_id,
    "location"
].iloc[0]

print("\nVerification:", updated_location == "Mumbai, Maharashtra")



# SCD Type 2 - Preserve supplier history

supplier_scd2 = supplier.copy()

# Add historical tracking columns
supplier_scd2["effective_start_date"] = "2026-01-01"
supplier_scd2["effective_end_date"] = pd.NaT
supplier_scd2["is_current"] = True

print("\nBefore SCD Type 2:")
print(supplier_scd2[
    supplier_scd2["supplier_id"] == "SUP00001"
])

# Expire the old supplier record
supplier_id = "SUP00001"

supplier_scd2.loc[
    supplier_scd2["supplier_id"] == supplier_id,
    "effective_end_date"
] = "2026-12-28"

supplier_scd2.loc[
    supplier_scd2["supplier_id"] == supplier_id,
    "is_current"
] = False

print("\nAfter Expiring Old Record:")
print(supplier_scd2[
    supplier_scd2["supplier_id"] == supplier_id
])


# Insert new supplier record
new_record = supplier_scd2[
    supplier_scd2["supplier_id"] == supplier_id
].iloc[0].copy()

new_record["location"] = "Mumbai, Maharashtra"
new_record["effective_start_date"] = "2026-12-28"
new_record["effective_end_date"] = pd.NaT
new_record["is_current"] = True

supplier_scd2 = pd.concat(
    [supplier_scd2, new_record.to_frame().T],
    ignore_index=True
)

print("\nFinal SCD Type 2 Records:")
print(supplier_scd2[
    supplier_scd2["supplier_id"] == supplier_id
].to_string(index=False))


# Validate SCD Type 2
supplier_history = supplier_scd2[
    supplier_scd2["supplier_id"] == supplier_id
]

print("\nSCD Type 2 Validation:")
print("Total records:", len(supplier_history))
print("Current records:", supplier_history["is_current"].sum())
print(
    "Historical records:",
    (supplier_history["is_current"] == False).sum()
)