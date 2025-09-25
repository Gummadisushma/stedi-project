STEDI HUMAN BALACE ANALYTICS - Data lake house project

1.Project Overview

This project builds a LAKEHOUSE SOLUTION AWS for STEDI's Step Trainer and Mobile App Data.
The pipeline processes raw landing zone data ---> trusted zone --> curated zone for MACHINE LEARNING models.

we use :

* AWS S3
* AWS glue(PySpark scripts)
* AWS Athena
* Python
* GitHub

----------------------------------------------------------------

2.Repository Structure:

* glue-scripts/--> python scripts for Glue jobs
* sql/--> SQL DDL scripts for Glue Tables 
* Screenshots/--> proof of Anthena Queries and results
* README.md --> Documentation

----------------------------------------------------------------
3.Steps Covered:

1.Landing Zone:

-Create Glue table for customer_landing, accelerometer_landing, Step_trainer_landing.
-Used Glue Studio job to transform ---> Trusted zone.

2. Trusted Zone:

-Filtered PII and cleaned customer data.
-Joined accelerometer and customer data
-Enabled dynamic schema updated.

3. Curated Zone:
 
-Joined customer_trusted + accelermoter_trusted.
-Created machine_learning_curated dataset by joining with step_trainer_trusted.

## Athena Query Results

* customer_landing ---> 962 rows 
* acceleremometer_landing ---> 81273 rows
* step_trainer_landing ---> 28680 rows

*customer_trusted ---> 482 rows
*accelerometer_trusted ---> 40981 rows
*step_trainer_landing --->14460 rows

*customer_curated ---> 482
*machine_learning_curated  ---> 43689

## How to Run 

1.Run Glue jobs in glue-scripts/ in which AWS Glue Studio.
2.Use Athena to query the tables with scripts in sql/ .
3.Verify results match the expected row counts.

## Screenshots

-See /screenshots for Athena query proofs.
