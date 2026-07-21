# Databricks notebook source
# MAGIC %run ../Includes/Copy-Datasets

# COMMAND ----------

from pyspark.sql import functions as F

# COMMAND ----------

def process_books_sales():
    
    orders_df = (spark.readStream.table("main.bookstore_eng_pro.orders_silver")
                        .withColumn("book", F.explode("books"))
                )

    books_df = spark.read.table("main.bookstore_eng_pro.current_books")

    query = (orders_df
                  .join(books_df, orders_df.book.book_id == books_df.book_id, "inner")
                  .writeStream
                     .outputMode("append")
                     .option("checkpointLocation", "abfss://bookstoreengpro@musicmetadataadls.dfs.core.windows.net/checkpoints/books_sales")
                     .trigger(availableNow=True)
                     .table("main.bookstore_eng_pro.books_sales")
    )

    query.awaitTermination()
    
process_books_sales()
