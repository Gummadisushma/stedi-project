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

# Script generated for node accelerometer trusted
accelerometertrusted_node1758775090894 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="accelerometer_trusted", transformation_ctx="accelerometertrusted_node1758775090894")

# Script generated for node step_trainer trusted
step_trainertrusted_node1758775090521 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="step_trainer_trusted", transformation_ctx="step_trainertrusted_node1758775090521")

# Script generated for node SQL Query
SqlQuery0 = '''
SELECT serialNumber,a.x,a.y,a.z, a.timestamp from s join a on 
s.sensorReadingTime = a.timestamp;
'''
SQLQuery_node1758776012458 = sparkSqlQuery(glueContext, query = SqlQuery0, mapping = {"a":accelerometertrusted_node1758775090894, "s":step_trainertrusted_node1758775090521}, transformation_ctx = "SQLQuery_node1758776012458")

# Script generated for node machine learning curated
EvaluateDataQuality().process_rows(frame=SQLQuery_node1758776012458, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1758774984802", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
machinelearningcurated_node1758775100525 = glueContext.getSink(path="s3://my-stedi24-bucket/machine learning/curated/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="machinelearningcurated_node1758775100525")
machinelearningcurated_node1758775100525.setCatalogInfo(catalogDatabase="stedi",catalogTableName="machine_learning_curated")
machinelearningcurated_node1758775100525.setFormat("json")
machinelearningcurated_node1758775100525.writeFrame(SQLQuery_node1758776012458)
job.commit()