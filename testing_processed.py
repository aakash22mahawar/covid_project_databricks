
from pyspark.sql.functions import *

# --------------------------------------------------
# 1. Read the testing dataset
# --------------------------------------------------
# This dataset already contains population, testing_rate
# and positivity_rate. No separate population dataset is needed.

df_test = (
    spark.read.format("csv")
    .option("header", "true")
    .option("inferSchema", "true")
    .load("abfss://raw@coviddadl.dfs.core.windows.net/ecdc/testing.csv")
)


# --------------------------------------------------
# 2. Read the date dimension lookup dataset
# --------------------------------------------------
# The date dimension contains daily dates along with
# year and week_of_year information.

df_date = (
    spark.read.format("csv")
    .option("header", "true")
    .option("inferSchema", "true")
    .load("abfss://raw@coviddadl.dfs.core.windows.net/ecdc/dim_date.csv")
)


# --------------------------------------------------
# 3. Derive the year-week column in the date dimension
# --------------------------------------------------
# Create a year-week value in the same format as testing.csv.
# Example: year = 2020 and week_of_year = 15
# Result: 2020-W15
#
# LPAD ensures that single-digit weeks have a leading zero.

df_date = df_date.withColumn(
    "year_week_derived",
    concat(
        col("year"),
        lit("-W"),
        lpad(col("week_of_year"), 2, "0")
    )
)

# Drop the existing year_week column because we use
# the newly derived year_week_derived column for joining.

df_date = df_date.drop("year_week")


# --------------------------------------------------
# 4. Join testing data with the date dimension
# --------------------------------------------------
# Match each testing record to all daily dates
# belonging to its respective year-week.
#
# INNER JOIN keeps only records with a matching date.

df_test = df_test.join(
    df_date,
    df_test.year_week == df_date.year_week_derived,
    "inner"
)


# --------------------------------------------------
# 5. Select the required columns
# --------------------------------------------------
# Keep the testing attributes and the actual date.
# Country lookup is intentionally excluded.

df_test = df_test.select(
    "country",
    "country_code",
    "new_cases",
    "tests_done",
    "population",
    "testing_rate",
    "positivity_rate",
    "testing_data_source",
    "year_week",
    "date"
)


# --------------------------------------------------
# 6. Group records and calculate weekly date boundaries
# --------------------------------------------------
# Each testing record now matches multiple daily dates.
#
# MIN(date) gives the first date of the week.
# MAX(date) gives the last date of the week.
#
# Grouping by the testing attributes retains the
# original testing metrics in the output.

df_test = (
    df_test
    .groupBy(
        "country",
        "country_code",
        "year_week",
        "new_cases",
        "tests_done",
        "population",
        "testing_rate",
        "positivity_rate",
        "testing_data_source"
    )
    .agg(
        min("date").alias("week_start_date"),
        max("date").alias("week_end_date")
    )
)


# --------------------------------------------------
# 7. Preview the processed data
# --------------------------------------------------

df_test.show(5, truncate=False)


# --------------------------------------------------
# 8. Write the processed data to ADLS Gen2
# --------------------------------------------------
# Overwrite the existing output with the latest results.

df_test.write \
    .format("csv") \
    .option("header", "true") \
    .mode("overwrite") \
    .save(
        "abfss://processed@coviddadl.dfs.core.windows.net/"
        "testing/"
    )
