
from pyspark.sql.functions import (
    col,
    split,
    regexp_extract,
    when,
    sum
)

# --------------------------------------------------
# 1. Read population data (TSV)
# --------------------------------------------------

df_pop = (
    spark.read.format("csv")
    .option("header", "true")
    .option("inferSchema", "true")
    .option("delimiter", "\t")
    .load(
        "abfss://raw@coviddadl.dfs.core.windows.net/"
        "population/population_by_age.tsv"
    )
)


# --------------------------------------------------
# 2. Read country lookup data (CSV)
# --------------------------------------------------

df_country = (
    spark.read.format("csv")
    .option("header", "true")
    .option("inferSchema", "true")
    .load(
        "abfss://raw@coviddadl.dfs.core.windows.net/"
        "ecdc/country_lookup.csv"
    )
)


# --------------------------------------------------
# 3. Select required population columns
# --------------------------------------------------

df_pop = df_pop.select(
    "indic_de,geo\\time",
    "2019 "
)


# --------------------------------------------------
# 4. Split the combined column into age group
#    and two-digit country code
# --------------------------------------------------

df_pop = df_pop.withColumn(
    "split_geo",
    split(col("indic_de,geo\\time"), ",")
)

df_pop = df_pop.withColumn(
    "age_group",
    col("split_geo")[0]
)

df_pop = df_pop.withColumn(
    "country_code",
    col("split_geo")[1]
)

# Remove the original combined column and intermediate array
df_pop = df_pop.drop(
    "split_geo",
    "indic_de,geo\\time"
)


# --------------------------------------------------
# 5. Left join population data with country lookup
# --------------------------------------------------

df_pop = df_pop.join(
    df_country,
    df_pop.country_code == df_country.country_code_2_digit,
    "left"
)


# --------------------------------------------------
# 6. Extract numeric values from the 2019 column
#    and convert them into DOUBLE
# --------------------------------------------------

numeric_value = regexp_extract(
    col("2019 "),
    r"(\d+(?:\.\d+)?)",
    1
)

df_pop = df_pop.withColumn(
    "2019_data",
    when(numeric_value != "", numeric_value)
    .otherwise(None)
    .cast("double")
)


# --------------------------------------------------
# 7. Drop unnecessary lookup columns
# --------------------------------------------------

df_pop = df_pop.drop(
    "country_code_2_digit",
    "country_code_3_digit",
    "continent"
)


# --------------------------------------------------
# 8. Pivot population data by age group
#    and aggregate the 2019 values
# --------------------------------------------------

df_pop = (
    df_pop
    .groupBy("country")
    .pivot("age_group")
    .agg(sum("2019_data"))
)


# --------------------------------------------------
# 9. Display final transformed dataset
# --------------------------------------------------

df_pop.show(5, False)

# --------------------------------------------------
# 10. Write transformed population data to ADLS Gen2
# --------------------------------------------------

df_pop.write \
    .format("csv") \
    .mode("overwrite") \
    .save(
        "abfss://processed@coviddadl.dfs.core.windows.net/"
        "population/population_by_age"
    )
