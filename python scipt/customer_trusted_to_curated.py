import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsgluedq.transforms import EvaluateDataQuality
from awsglue.dynamicframe import DynamicFrame
from pyspark.sql import functions as SqlFuncs

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Default ruleset used by all target nodes with data quality enabled
DEFAULT_DATA_QUALITY_RULESET = """
    Rules = [
        ColumnCount > 0
    ]
"""

# Script generated for node customer_trusted
customer_trusted_node1745299124281 = glueContext.create_dynamic_frame.from_options(format_options={"multiLine": "false"}, connection_type="s3", format="json", connection_options={"paths": ["s3://practiseudacity82754/customer/trusted/"], "recurse": True}, transformation_ctx="customer_trusted_node1745299124281")

# Script generated for node accelerometer_trusted
accelerometer_trusted_node1745299122221 = glueContext.create_dynamic_frame.from_options(format_options={"multiLine": "false"}, connection_type="s3", format="json", connection_options={"paths": ["s3://practiseudacity82754/accelerometer/trusted/"], "recurse": True}, transformation_ctx="accelerometer_trusted_node1745299122221")

# Script generated for node privacyfilter
privacyfilter_node1745299127586 = Join.apply(frame1=customer_trusted_node1745299124281, frame2=accelerometer_trusted_node1745299122221, keys1=["email"], keys2=["user"], transformation_ctx="privacyfilter_node1745299127586")

# Script generated for node Drop Fields
DropFields_node1745299269670 = DropFields.apply(frame=privacyfilter_node1745299127586, paths=["z", "user", "y", "x", "timestamp"], transformation_ctx="DropFields_node1745299269670")

# Script generated for node Drop Duplicate rows
DropDuplicaterows_node1745299344932 =  DynamicFrame.fromDF(DropFields_node1745299269670.toDF().dropDuplicates(), glueContext, "DropDuplicaterows_node1745299344932")

# Script generated for node customer_curated
EvaluateDataQuality().process_rows(frame=DropDuplicaterows_node1745299344932, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1745299105045", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})

customer_curated_node1745299389035 = glueContext.write_dynamic_frame.from_options(frame=DropDuplicaterows_node1745299344932, connection_type="s3", format="json", connection_options={"path": "s3://practiseudacity82754/customer/curated/", "partitionKeys": []}, transformation_ctx="customer_curated_node1745299389035")

job.commit()