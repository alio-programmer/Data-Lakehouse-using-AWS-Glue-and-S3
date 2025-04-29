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

# Script generated for node accelerometer
accelerometer_node1745317859356 = glueContext.create_dynamic_frame.from_catalog(database="stedi_project", table_name="accelerometer_trusted", transformation_ctx="accelerometer_node1745317859356")

# Script generated for node step_trust
step_trust_node1745319687417 = glueContext.create_dynamic_frame.from_options(format_options={"multiLine": "false"}, connection_type="s3", format="json", connection_options={"paths": ["s3://practiseudacity82754/step_trainer/trusted/"], "recurse": True}, transformation_ctx="step_trust_node1745319687417")

# Script generated for node SQL Query
SqlQuery0 = '''
select * from st
join acc
on st.sensorreadingtime=acc.timestamp;
'''
SQLQuery_node1745317923756 = sparkSqlQuery(glueContext, query = SqlQuery0, mapping = {"acc":accelerometer_node1745317859356, "st":step_trust_node1745319687417}, transformation_ctx = "SQLQuery_node1745317923756")

# Script generated for node machine_curated
EvaluateDataQuality().process_rows(frame=SQLQuery_node1745317923756, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1745319178476", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
machine_curated_node1745319351584 = glueContext.write_dynamic_frame.from_options(frame=SQLQuery_node1745317923756, connection_type="s3", format="json", connection_options={"path": "s3://practiseudacity82754/step_trainer/curated/", "partitionKeys": []}, transformation_ctx="machine_curated_node1745319351584")

job.commit()
