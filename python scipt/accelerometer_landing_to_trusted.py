import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsgluedq.transforms import EvaluateDataQuality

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

# Script generated for node accelerometer_landing
accelerometer_landing_node1745296816201 = glueContext\
                                          .create_dynamic_frame\
                                          .from_options(format_options={"multiLine": "false"},
                                                        connection_type="s3",
                                                        format="json",
                                                        connection_options={"paths": [
                                                            "s3://practiseudacity82754/accelerometer/landing/"
                                                            ], "recurse": True},
                                                        transformation_ctx="accelerometer_landing_node1745296816201")

# Script generated for node customer_trsuted
customer_trsuted_node1745296814301 = glueContext\
                                     .create_dynamic_frame\
                                     .from_options(format_options={"multiLine": "false"},
                                                   connection_type="s3",
                                                   format="json",
                                                   connection_options={"paths": [
                                                       "s3://practiseudacity82754/customer/trusted/"
                                                       ], "recurse": True},
                                                   transformation_ctx="customer_trsuted_node1745296814301")

# Script generated for node Join
Join_node1745296819726 = Join.apply(frame1=accelerometer_landing_node1745296816201,
                                    frame2=customer_trsuted_node1745296814301,
                                    keys1=["user"],
                                    keys2=["email"],
                                    transformation_ctx="Join_node1745296819726")

# Script generated for node filter_fields
filter_fields_node1745298273072 = DropFields.apply(frame=Join_node1745296819726,
                                                   paths=["customername",
                                                          "email",
                                                          "phone",
                                                          "birthday",
                                                          "serialnumber",
                                                          "registrationdate",
                                                          "lastupdatedate",
                                                          "sharewithresearchasofdate",
                                                          "sharewithpublicasofdate",
                                                          "sharewithfriendsasofdate"],
                                                   transformation_ctx="filter_fields_node1745298273072")

# Script generated for node accelerometer_trusted
EvaluateDataQuality().process_rows(frame=filter_fields_node1745298273072,
                                   ruleset=DEFAULT_DATA_QUALITY_RULESET,
                                   publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1745296790536",
                                                       "enableDataQualityResultsPublishing": True},
                                   additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})

accelerometer_trusted_node1745298344302 = glueContext\
                                          .write_dynamic_frame\
                                          .from_options(frame=filter_fields_node1745298273072,
                                                        connection_type="s3",
                                                        format="json",
                                                        connection_options={
                                                            "path": "s3://practiseudacity82754/accelerometer/trusted/",
                                                            "partitionKeys": []},
                                                        transformation_ctx="accelerometer_trusted_node1745298344302")


job.commit()
