from airflow.sdk import dag, task
from datetime import datetime
from pathlib import Path
import pandas as pd
import pendulum


# Define project directories
##BASE_DIR = Path.home() / "airflow_project"  # root directory for the Airflow project
BASE_DIR = Path(__file__).resolve().parent.parent  # Path(__file__) creates a Path object.  .resolve() resolves the absolute file path.  .parent moves up one directory to dags
DATA_FILE = BASE_DIR / "data"/ "departmental_expenses.csv"  #location of the source data file
REPORT_FILE = BASE_DIR / "reports" / "financial_report.csv" #destination for the generated report


# the @dag decorator tells Airflow that the function underneath it defines a workflow (DAG) and provides metadata about the DAG.
@dag(
    dag_id="financial_reporting_dag", # unique identifier for the DAG
    start_date=pendulum.datetime(
        2026,12,20, tz="American/Indiana/Indianapolis"
    ), # start date for the DAG
    ## schedule=None, # schedule interval for the DAG (None means it will not run on a schedule, we will trigger it manually)
    schedule="0 8 * * 1-5",
    catchup=False, # whether to catch up on missed runs (False means it will not run for past dates)
    tags=["finance", "reporting"] # tags for the DAG (used for categorization and filtering in the Airflow UI)
)
def financial_reporting():
    @task() # converts a regular Python function into an Airflow task that can be monitored, executed and retired as part of the DAG
    def extract_data():
        # Read the CSV file into a pandas DataFrame
        df = pd.read_csv(DATA_FILE)

        # convert missing values for JSON compatibility
        df = df.astype(object).where(pd.notna(df), None)
            # .astype(object) allows columns to hold Python objecs, including None
            # .where(condition, None) keeps values where the condition is True, else None
            # condition argument>> pd.notna(df) checks for non-missing values

        print(df)

        return df.to_dict(orient="records")  # Convert DataFrame to a list of dictionaries for easier processing


    @task()
    def validate_data(records):
        df = pd.DataFrame(records)  # Convert the list of dictionaries (XCom) back to a DataFrame for validation

        required_columns = ["department", "budget", "actual"]

        if not all(col in df.columns for col in required_columns): # confirm that all required columns are present in the DataFrame
            raise ValueError("Missing financial data") # stops the task if any required column is missing

        if df[required_columns].isnull().any().any(): # check for any missing values in the required columns
            raise ValueError("Missing financial data")

        for col in ["budget", "actual"]:
            df[col] = pd.to_numeric(df[col], errors="raise") # Convert columns to numeric, raising an error if conversion fails

        print("Data validation passed")

        return df.to_dict(orient="records")  # Return the validated data as a list of dictionaries


    @task()
    def transform_data(records):
        df = pd.DataFrame(records) # reconstructs our Dataframe from XCom

        # calculate budget variance
        df["variance"] = df["actual"] - df["budget"] # Creates a calculated column for variance

        # calculate budget execution percentage
        df["execution_pct"] = (
            df["actual"] / df["budget"].replace(0, float("nan")) * 100
        ).round(2)

        # flag departments over budget (boolean comparison)
        df["over_budget"] = df["actual"] > df["budget"]

        # ensure JSON compatibility for XCom
        df = df.astype(object).where(pd.notna(df), None) # replace missing with None for JSON

        print(df)

        return df.to_dict(orient="records") # prepares the result for the next task


    @task()
    def generate_report(records):
        df = pd.DataFrame(records)

        # ensure the reports directory exists
        REPORT_FILE.parent.mkdir(parents=True, exist_ok=True) # creates missing parent directories if needed

        # export financial report
        df.to_csv(REPORT_FILE, index=False) # exports to csv file. inex=False excludes the df index from the report

        print(f"Financial report saved to: {REPORT_FILE}")

        return str(REPORT_FILE) # converts the path object into a string


    extracted = extract_data()
    validated = validate_data(extracted) #establishes a dependency between tasks
    transformed = transform_data(validated)
    generate_report(transformed)


financial_reporting()
