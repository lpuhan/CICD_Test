from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as t
from pyspark.sql import Window

spark = SparkSession.builder.appName("Spark DataFrames").getOrCreate()

schema = t.StructType(
    [t.StructField("Item_Identifier",t.StringType(),True)
     ,t.StructField("Item_Weight",t.IntegerType(),True)
     ,t.StructField("Item_Fat_Content",t.StringType(),True)
     ,t.StructField("Item_Visibility",t.DoubleType(),True)
     ,t.StructField("Item_Type",t.StringType(),True)
     ,t.StructField("Item_MRP",t.DoubleType(),True)
     ,t.StructField("Outlet_Identifier",t.StringType(),True)
     ,t.StructField("Outlet_Establishment_Year",t.StringType(),True)
     ,t.StructField("Outlet_Size",t.StringType(),True)
     ,t.StructField("Outlet_Location_Type",t.StringType(),True)
     ,t.StructField("Outlet_Type",t.StringType(),True)
     ,t.StructField("Item_Outlet_Sales",t.DoubleType(),True)
    ]
)

try:
    df = spark.read.format('csv')\
        .option("delimiter", ",")\
        .option("inferSchema", "false")\
        .option('header'True)\
        .schema(schema,True)\
        .load("/Volumes/catlogtest/schema_test_cicd/test_volume/Sales.csv", header=True,schema=True)


    df.show()
except (TypeError, ValueError) as data_err:
    logger.error(f"Data type mismatch against defined schema: {data_err}", exc_info=True)
    raise
except AnalysisException as spark_err:
    logger.error(f"Spark AnalysisException during DataFrame creation: {spark_err}", exc_info=True)
    raise
except Exception as e:
    logger.error(f"Unexpected error creating DataFrame: {e}", exc_info=True)
    raise

