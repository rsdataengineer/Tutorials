"""
Apache Airflow DAG Example
--------------------------

AIRFLOW CONCEPTS (THEORY):

1. DAG (Directed Acyclic Graph) - It is a graphical representation of a worklow, just like a flowchart with collection of tasks and defined dependencies betweeen them. 
   - Directed → the workflow is directed, meaning it has a specific direction
   - Acyclic → the workflow is a cyclic meaning no loops allowed
   - Graph → the workflow is in graph, meaning it has task and dependencies between them

In Airflow, DAG defines *what* should run and *when*. 

2. Operator
   - An operator represents a *single unit of work*
   Example of operators:
    - PythonOperator - it runs a Python function
    - Bash Operator - it runs a shell command
    - Email Operator - it sends an email
    An operator does NOT run by itself, it must be part of a DAG.

3. Task
   - A task is an instance of an operator in a DAG.
   - Simply put, a task is *what* gets executed when the DAG runs and is created when a task is defined or instantiated in the DAG
   - Example: PythonOperator(...) becomes a task in the DAG.

4. Scheduler
    - it is a component of Airflow that defines *when* tasks should run. It describes the scheduling when the tasks should be executed based on the DAG and its dependencies.

5. Executor:
    - executor defines *how* the tasks are run lik on a local machine, or distributed systems like Celery, Kubernetes, etc.
"""

# -------------------------
# IMPORTS
# -------------------------

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

# -------------------------
# PYTHON FUNCTION
# -------------------------
# This function will be executed by PythonOperator
def my_python_task():
   print("Hello! This Python task runs every day at 7 AM")

# -------------------------
# DEFAULT ARGUMENTS
# -------------------------
# Common arguements or parameters that are appplied to the tasks in the DAG
# 
default_args = {
    "owner": "airflow",  #Owner of the DAG
    "depends_on_past": False, #Do not wait for previous run
    "retries": 1,     # Retry once on failure
    "retry_delay": timedelta(minutes=5), #Wait 5 mins before retry
}


# -------------------------
# DAG DEFINITION
# -------------------------
"""
1. At the time of DAG instantiation, we define:
    - dag_id: Unique identifier for DAG
    - description: Brief description of DAG
    - default_args: default arguments for tasks
    - schedule_interval: defines *when* the DAG runs (CRON expression or preset like '@daily')
    - start_date: date when DAG should start
"""

with DAG(
   dag_id = "daily_7am",
   description = "DAG that runs daily at 7AM",
   default_args = default_args,
   schedule_interval = "0 7 * * *",
   start_date = datetime(2024, 1, 1),
) as dag:
   
    # -------------------------
    # PYTHON OPERATOR
    # -------------------------

# PythonOperator Task - it executes a Python callable or function:
python_task = PythonOperator(
   task_id = "run my python task",
   python_callable = my_python_task
)


# BashOperator Task - it executes a bash command:
bash_task = BashOperator(
   task_id = "run bash task",
   bash_command = "echo 'Hello! This bash task runs every day''"
)

#Task Dependencies - This defines the order of execution of tasks in the DAG:
python_task >> bash_task
# This means python_task will run first, followed by bash_task

# Alternatively, you can also define dependencies like this:
bash_task.set_upstream(python_task)
python_task.set_downstream(bash_task)

"""
AIRFLOW END TO END ORCHESTRATION EXAMPLE:
=========================================

BUSINESS FLOW SCENARIO:
1. Extract data from S3 (path-rawdata/testdata)
2. Remove nulls and duplicates
3. Write cleaned data back to S3 with data partition
4. Send email notification
5. Print shell confirmation message

AIRFLOW THEORY:
- DAG: Defines workflow & execution order
- Operator: A single unit of work
    - PythonOperator: Executes Python logic
    - EmailOperator: Sends notification email
    - BashOperator: Executes shell command
- Scheduler: Defines *when* tasks run
- Executor: Defines *how* tasks run
"""

#Imports

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.email import EmailOperator
from datetime import datetime, timedelta
import pandas as pd
import boto3
import io

#Python Business Logic

def extract_clean_write(**context):
    """
    ETL Function:
    - Reads data from S3
    - Removes nulls and duplicates
    - Writes partitioned cleaned data back to S3
    """
    
    #S3 configuration
    input_bucket = "rawdata-path"
    input_key = "testdata/input_data.csv"
    output_bucket = "cleandata-path"
    execution_date = context["ds"]

    #Initialize S3 client and Read from S3
    s3 = boto3.client("s3")
    response =s3.get_object(
        Bucket=input_bucket, 
        Key=input_key
        )
    df = pd.read_csv(response["Body"])

    #Data Cleaning: Remove nulls and duplicates
    df_cleaned = df.dropna().drop_duplicates()

    #Write cleaned and partitioned data back to S3
    output_key = {
        f"cleaned_data/date={execution_date}/cleaned_data.csv"
    }

    buffer = io.StringIO()
    df_cleaned.to_csv(buffer, index=False)

    s3.put_object(
        Bucket = output_bucket,
        Key = output_key,
        Body = buffer.getvalue()
    )
    print ("Cleaned data written to S3 ://{output_bucket}/{output_key}")

#Default Arguments
default_args = {
"owner" : "airflow",
"depends_on_past" : False,
"retries" : 1,
"retry_delay" : timedelta(minutes=5),
}

#DAG Definition
with DAG(
    dag_id = "s3_etl_workflow",
    description = "Daily ETL Workflow",
    default_args = default_args,
    schedule_interval = "0 6 * * *",
    start_date = datetime(2025, 1, 10),
    catchup = False,
)

#PythonOperator Task - ETL Process
etl_task = PythonOperator(
    task_id = "S3-ETL-Task",
    python_callable = extract_clean_write,
    provide_context = True,
)

#EmailOperator Task - Send Notification Email
email_task = EmailOperator(
    task_id = "send_email_notification",
    to = ["rajdataengineer512@gmail.com"],
    subject = "ETL Workflow Completed",
    html_content = "<h3>The ETL workflow has been successfully completed.</h3>",
)

#BashOperator Task - Print Confirmation Message
bash_task = BashOperator(
    task_id = "print_confirmation_message",
    bash_command = "echo 'ETL Workflow Completed Successfully!'"
)

#Task Dependencies
etl_task >> email_task >> bash_task








