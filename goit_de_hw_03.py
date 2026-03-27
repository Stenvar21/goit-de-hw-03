from pyspark.sql import SparkSession
import pyspark.sql.functions as F

spark = SparkSession.builder.appName("Goit_de_hw_03").getOrCreate()

df_users = spark.read.csv("./csv_data/users.csv", header=True, inferSchema=True)
df_products = spark.read.csv("./csv_data/products.csv", header=True, inferSchema=True)
df_purchases = spark.read.csv("./csv_data/purchases.csv", header=True, inferSchema=True)

# Task 1
# df_users.show()
# df_products.show()
# df_purchases.show()

clean_df_users = df_users.dropna()
clean_df_products = df_products.dropna()
clean_df_purchases = df_purchases.dropna()

# Task 2
# clean_df_products.show()
# clean_df_purchases.show()
# clean_df_users.show()

# Task 3
# total_sum_category = (
#     clean_df_products
#     .join(
#       clean_df_purchases, on="product_id", how="inner"
#     )
#     .groupBy("category")
#     .agg(
#       F.round(F.sum(F.col("price") * F.col("quantity"))).alias("total_sum")
#     )
# )

# total_sum_category.show()

# Task 4
total_sum_category_18_25 = (
    clean_df_products
    .join(
        clean_df_purchases, on="product_id", how="inner"
    )
    .join(
        clean_df_users, on="user_id", how="inner"
    )
    .where(F.col("age").between(18,25))
    .groupBy("category")
    .agg(
        F.round(F.sum(F.col("price") * F.col("quantity"))).alias("total_sum")
    )
)
# Task 4
# total_sum_category_18_25.show()

# Task 5
all_total_18_25 = total_sum_category_18_25.agg(F.sum("total_sum")).collect()[0][0]
print(all_total_18_25)

categoty_percentages = total_sum_category_18_25.withColumn(
    "percentage",
    F.round((F.col("total_sum") / all_total_18_25) * 100, 2)
)
# Task 5
# categoty_percentages.show()

# Task 6
categoty_percentages_3_biggest = (
    categoty_percentages
    .orderBy(F.col("percentage").desc())
    .limit(3)
)

categoty_percentages_3_biggest.show()



spark.stop()