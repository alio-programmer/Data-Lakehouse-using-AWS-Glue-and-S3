# Data Lakehouse using AWS Glue and S3

A data lakehouse on AWS that prepares sensor data for machine learning. It uses data from the STEDI Step Trainer, a device that guides people through balance exercises and measures distance with a motion sensor. A companion phone app records accelerometer readings at the same time.

The pipeline combines both sets of readings into one dataset for training a model to detect steps. It only uses data from customers who agreed to share it for research.

This is based on Udacity's STEDI project, which provides the [sample data](https://github.com/udacity/nd027-Data-Engineering-Data-Lakes-AWS-Exercises/tree/main/project/starter).

**Built with:** Amazon S3, AWS Glue (PySpark), AWS Glue Data Catalog and Amazon Athena.

## How it works

The data is stored as JSON files in S3, in three zones:

- **Landing:** raw data
- **Trusted:** only data from customers who agreed to share it for research
- **Curated:** trusted data, joined and ready to use

Five Glue jobs move the data through the zones:

```mermaid
flowchart TB
    cl["customer_landing"]
    al["accelerometer_landing"]
    sl["step_trainer_landing"]
    ct["customer_trusted<br/>(job 1)"]
    at["accelerometer_trusted<br/>(job 2)"]
    cc["customer_curated<br/>(job 3)"]
    st["step_trainer_trusted<br/>(job 4)"]
    ml["machine_curated<br/>(job 5)"]

    cl --> ct
    ct --> at
    al --> at
    ct --> cc
    at --> cc
    cc --> st
    sl --> st
    st --> ml
    at --> ml
```

| Job | Script | What it keeps | Output folder |
| --- | --- | --- | --- |
| 1 | [customer_landing_to_trusted.py](python%20scipt/customer_landing_to_trusted.py) | Customers who agreed to share their data for research (`shareWithResearchAsOfDate` is set) | `customer/trusted/` |
| 2 | [accelerometer_landing_to_trusted.py](python%20scipt/accelerometer_landing_to_trusted.py) | Accelerometer readings from those customers, matched by email | `accelerometer/trusted/` |
| 3 | [customer_trusted_to_curated.py](python%20scipt/customer_trusted_to_curated.py) | Trusted customers who have accelerometer readings, without duplicates | `customer/curated/` |
| 4 | [step_trainer_trusted.py](python%20scipt/step_trainer_trusted.py) | Step trainer readings from those customers, matched by serial number | `step_trainer/trusted/` |
| 5 | [machine_learning_curated.py](python%20scipt/machine_learning_curated.py) | Step trainer and accelerometer readings, matched by timestamp | `step_trainer/curated/` |

## Results

Row counts after running all five jobs. Select a number to see the Athena query result.

| Data | Landing | Trusted | Curated |
| --- | ---: | ---: | ---: |
| Customers | [956](screenshots/customer/customer_landing_result.png) | [482](screenshots/customer/customer_trusted_result.png) | [482](screenshots/customer/customer_curated_result.png) |
| Accelerometer readings | [81,273](screenshots/accelerometer/accelerometer_landing-result.png) | [40,981](screenshots/accelerometer/accelerometer_trusted_result.png) | |
| Step trainer readings | [28,680](screenshots/step_trainer/step_trainer_landing_result.png) | [14,460](screenshots/step_trainer/step_trainer_trusted_result.png) | |
| Machine learning dataset | | | [43,681](screenshots/step_trainer/machine%20curated%20result.png) |

## Repository layout

```text
.
├── Athena SQL scripts/          SQL that creates the three landing tables
│   ├── accelerometer_landing.sql
│   ├── customer_landing.sql
│   └── step_trainer_landing.sql
├── python scipt/                The five Glue jobs
│   ├── accelerometer_landing_to_trusted.py
│   ├── customer_landing_to_trusted.py
│   ├── customer_trusted_to_curated.py
│   ├── machine_learning_curated.py
│   └── step_trainer_trusted.py
├── screenshots/                 Athena queries and results for each table
└── *.docx                       Project report with the query screenshots
```

## Running the project

You need an AWS account with access to S3, Glue and Athena.

**1. Create an S3 bucket and upload the data.** Copy the `customer`, `accelerometer` and `step_trainer` folders from the [sample data](https://github.com/udacity/nd027-Data-Engineering-Data-Lakes-AWS-Exercises/tree/main/project/starter) into the bucket. The files should end up in `customer/landing/`, `accelerometer/landing/` and `step_trainer/landing/`.

**2. Set your bucket name.** Replace `practiseudacity82754` with the name of your bucket in all five Python scripts and all three SQL files.

**3. Create the database and landing tables.** Open Athena and set a query result location if you have not used it before. Create the database, then run the three files in `Athena SQL scripts/`.

```sql
CREATE DATABASE IF NOT EXISTS stedi_project;
```

**4. Create two more tables.** Jobs 4 and 5 read `customer_curated` and `accelerometer_trusted` from the Glue Data Catalog, but the jobs only write files to S3 and do not create tables. Both tables have the same columns as their landing tables, so copy the landing SQL and change the table name and location:

| New table | Copy from | Location |
| --- | --- | --- |
| `customer_curated` | `customer_landing.sql` | `s3://your-bucket/customer/curated/` |
| `accelerometer_trusted` | `accelerometer_landing.sql` | `s3://your-bucket/accelerometer/trusted/` |

The other outputs only need tables if you want to query them in Athena.

**5. Create the Glue jobs.** In the AWS Glue console, create one Spark job for each script in `python scipt/`, using the script editor to upload it. The IAM role for the jobs needs the `AWSGlueServiceRole` policy and permission to read from and write to your bucket.

**6. Run the jobs in order, from 1 to 5.** Wait for each one to finish, because later jobs read what earlier jobs wrote. You can compare your row counts with the [results](#results) above.

The jobs do not clear old output. Before running a job again, empty its output folder, or the rows will be duplicated.
