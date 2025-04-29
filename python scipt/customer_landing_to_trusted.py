import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsgluedq.transforms import EvaluateDataQuality
from awsglue import DynamicFrame

def sparkSqlQuery(glueContext, query, mapping, transformation_ctx) -> DynamicFrame:
    for alias, frame in mapping.items():
        frame.toDF().createOrReplaceTempView(alias)
    result = spark.sql(query)
    return DynamicFrame.fromDF(result, glueContext, transformation_ctx)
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

# Script generated for node customer landing
customerlanding_node1745296391789 = glueContext\
                                    .create_dynamic_frame\
                                    .from_options(format_options={"multiLine": "false"},
                                                  connection_type="s3", format="json",
                                                  connection_options={"paths": [
                                                      "s3://practiseudacity82754/customer/landing/"
                                                      ], "recurse": True},
                                                  transformation_ctx="customerlanding_node1745296391789")

# Script generated for node privacyfilter
SqlQuery0 = '''
select * from myDataSource
where shareWithResearchAsOfDate is not null

'''
privacyfilter_node1745296396093 = sparkSqlQuery(glueContext, query = SqlQuery0,
                                                mapping = {"myDataSource":customerlanding_node1745296391789},
                                                transformation_ctx = "privacyfilter_node1745296396093")

# Script generated for node customer trusted
EvaluateDataQuality().process_rows(frame=privacyfilter_node1745296396093,
                                   ruleset=DEFAULT_DATA_QUALITY_RULESET,
                                   publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1745296368091",
                                                       "enableDataQualityResultsPublishing": True},
                                   additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})

customertrusted_node1745296399578 = glueContext.write_dynamic_frame.from_options(frame=privacyfilter_node1745296396093,
                                                                                 connection_type="s3",
                                                                                 format="json",
                                                                                 connection_options={
                                                                                     "path": "s3://practiseudacity82754/customer/trusted/",
                                                                                     "partitionKeys": []},
                                                                                 transformation_ctx="customertrusted_node1745296399578")


job.commit()
