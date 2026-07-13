#Verticalize data
import csv
import pandas as pd

# Load CSV file
df = pd.read_csv("/path/to/file.csv")

# Get first and last column
first_col = df.columns[0] #ID
last_col = df.columns[-1] #target

df_vertical = df.melt(
    id_vars=[first_col, last_col],   # keep first and last columns as identifiers
    var_name="C",                    # column name for features
    value_name="V"                   # column name for values
)

# OPTIONAL: Rename first and last columns to I and Y 
df_vertical = df_vertical.rename(columns={first_col: 'I', last_col: 'Y'})

# OPTIONAL: Reorder columns so 'target column i.e Y' is the last column 
cols = [col for col in df_vertical.columns if col != "Y"] + ["Y"]
df_vertical = df_vertical[cols]

# Save as CSV
df_vertical.to_csv("verticalized_data.csv", index=False)
