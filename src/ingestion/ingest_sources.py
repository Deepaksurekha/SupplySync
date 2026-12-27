import pandas as pd

# Define source data location
source_path = "data/source/"

# Read the four source datasets
suppliers = pd.read_csv(source_path + "supplier.csv")
procurement = pd.read_csv(source_path + "procurement.csv")
inventory = pd.read_csv(source_path + "inventory.csv")
shipments = pd.read_csv(source_path + "shipment.csv")

# Display dataset information
print("Supplier Data:", suppliers.shape)
print("Procurement Data:", procurement.shape)
print("Inventory Data:", inventory.shape)
print("Shipment Data:", shipments.shape)

# Display first 5 records from each dataset

print("\nSUPPLIER DATA")
print(suppliers.head())

print("\nPROCUREMENT DATA")
print(procurement.head())

print("\nINVENTORY DATA")
print(inventory.head())

print("\nSHIPMENT DATA")
print(shipments.head())


print("\nSUPPLIER INFO")
suppliers.info()

print("\nPROCUREMENT INFO")
procurement.info()

print("\nINVENTORY INFO")
inventory.info()

print("\nSHIPMENT INFO")
shipments.info()

# missing values check

print("\nSUPPLIER COLUMNS")
print(suppliers.columns.tolist())

print("\nPROCUREMENT COLUMNS")
print(procurement.columns.tolist())

print("\nINVENTORY COLUMNS")
print(inventory.columns.tolist())

print("\nSHIPMENT COLUMNS")
print(shipments.columns.tolist())

print("\nSUPPLIER MISSING VALUES")
print(suppliers.isnull().sum())

print("\nPROCUREMENT MISSING VALUES")
print(procurement.isnull().sum())

print("\nINVENTORY MISSING VALUES")
print(inventory.isnull().sum())

print("\nSHIPMENT MISSING VALUES")
print(shipments.isnull().sum())

# Check for duplicates

print("\nDUPLICATE RECORDS")

print("Supplier:", suppliers.duplicated().sum())
print("Procurement:", procurement.duplicated().sum())
print("Inventory:", inventory.duplicated().sum())
print("Shipment:", shipments.duplicated().sum())

# Check for unique values in each dataset

print("\nUNIQUE ID CHECK")

print("Supplier IDs:", suppliers["supplier_id"].nunique())
print("Procurement IDs:", procurement["purchase_order_id"].nunique())
print("Inventory IDs:", inventory["inventory_id"].nunique())
print("Shipment IDs:", shipments["shipment_id"].nunique())

# Check data types of important columns

print("\nDATE COLUMN DATA TYPES")

print("Purchase Date:", procurement["purchase_date"].dtype)
print("Shipment Date:", shipments["shipment_date"].dtype)
print("Expected Delivery:", shipments["expected_delivery_date"].dtype)
print("Actual Delivery:", shipments["actual_delivery_date"].dtype)