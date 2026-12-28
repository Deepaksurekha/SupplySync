import pandas as pd
from pathlib import Path

# Define Silver data path
silver_path = Path("data/silver")

# Load existing procurement data
procurement = pd.read_csv(
    silver_path / "procurement.csv"
)

# Create a working copy
procurement_cdc = procurement.copy()

# Create change tracking column
from datetime import datetime

procurement_cdc["last_updated"] = pd.NaT

print("CDC environment prepared successfully!")

print("Existing records:", len(procurement_cdc))
print("Columns:", procurement_cdc.columns.tolist())


# CDC INSERT OPERATION

new_record = pd.DataFrame([{
    "purchase_order_id": "CDC_PO_001",
    "supplier_id": "SUP00001",
    "product_id": "PROD0001",
    "quantity": 50,
    "purchase_date": "2026-12-28",
    "total_cost": 25000,
    "last_updated": datetime.now()
}])

# Insert new record into existing data
procurement_cdc = pd.concat(
    [procurement_cdc, new_record],
    ignore_index=True
)

print("\nINSERT OPERATION")
print("Records after insertion:", len(procurement_cdc))
print(procurement_cdc.tail(1))




# CDC UPDATE OPERATION

from datetime import datetime

target_po_id = "PO00000218"

# Get old quantity
old_quantity = procurement_cdc.loc[
    procurement_cdc["purchase_order_id"] == target_po_id,
    "quantity"
].iloc[0]

# Update quantity
procurement_cdc.loc[
    procurement_cdc["purchase_order_id"] == target_po_id,
    "quantity"
] = old_quantity + 10

# Record update timestamp
procurement_cdc.loc[
    procurement_cdc["purchase_order_id"] == target_po_id,
    "last_updated"
] = datetime.now()

print("\nUPDATED RECORD DETAILS")

print(
    procurement_cdc[
        procurement_cdc["purchase_order_id"] == target_po_id
    ]
)



# WATERMARK-BASED INCREMENTAL LOADING

watermark = pd.Timestamp("2026-12-28 11:07:51")

incremental_data = procurement_cdc[
    procurement_cdc["last_updated"] > watermark
]

print("\nWATERMARK INCREMENTAL LOADING")

print("Previous watermark:", watermark)
print("New or updated records:", len(incremental_data))

print(
    incremental_data[
        ["purchase_order_id", "quantity", "last_updated"]
    ]
)




# CDC SOFT DELETE OPERATION

target_po_id = "PO00000218"

# Create deletion tracking column
procurement_cdc["is_deleted"] = False

# Mark the selected record as deleted
procurement_cdc.loc[
    procurement_cdc["purchase_order_id"] == target_po_id,
    "is_deleted"
] = True

print("\nSOFT DELETE OPERATION")

print(
    procurement_cdc[
        procurement_cdc["purchase_order_id"] == target_po_id
    ]
)

print("Total records:", len(procurement_cdc))

print(
    "Deleted records:",
    procurement_cdc["is_deleted"].sum()
)



# FINAL CDC VALIDATION

print("\nFINAL CDC VALIDATION")

print("Total records:", len(procurement_cdc))

print(
    "Duplicate purchase orders:",
    procurement_cdc["purchase_order_id"].duplicated().sum()
)

print(
    "Inserted PO exists:",
    (procurement_cdc["purchase_order_id"] == "CDC_PO_001").any()
)

print(
    "Deleted PO exists:",
    (procurement_cdc["purchase_order_id"] == "PO00000218").any()
)




# ACTIVE AND DELETED RECORDS

active_records = procurement_cdc[
    procurement_cdc["is_deleted"] == False
]

deleted_records = procurement_cdc[
    procurement_cdc["is_deleted"] == True
]

print("\nACTIVE AND DELETED RECORD SUMMARY")

print("Active records:", len(active_records))
print("Deleted records:", len(deleted_records))

print("\nDeleted Purchase Orders:")
print(deleted_records["purchase_order_id"])