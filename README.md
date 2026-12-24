# Automated Financial Reporting Pipeline

## Project Overview

An automated ETL pipeline built using Apache Airflow, Python, and pandas to process departmental budget and expenditure data, enforce data quality controls, and generate financial reports.

This project combines my 22 years of federal financial management experience with my technical skills in data engineering and automation.

## Technologies Used

- Apache Airflow — Workflow orchestration
- Python — Data processing and automation
- pandas — Data validation and transformation
- Ubuntu / WSL — Linux development environment
- VS Code — Development environment
- Git / GitHub — Version control

## Pipeline Architecture

```text
Source CSV
    |
    v
extract_data
    |
    v
validate_data
    |
    v
transform_data
    |
    v
generate_report
    |
    v
Financial Report CSV
```

## Pipeline Components

| Task | Description |
|---|---|
| extract_data | Reads departmental financial data from a CSV file |
| validate_data | Checks required columns, missing values, and numeric data types |
| transform_data | Calculates financial performance metrics |
| generate_report | Exports transformed data to a CSV report |

## Financial Metrics

- Budget variance: Actual expenditure minus budget
- Execution percentage: Actual expenditure divided by budget multiplied by 100
- Over-budget indicator: Identifies departments exceeding their budget

## Sample Output

| Department | Budget | Actual | Variance | Execution % | Over Budget |
|---|---:|---:|---:|---:|---|
| Operations | 10,000 | 10,500 | 500 | 105.0 | True |
| Training | 4,000 | 3,700 | -300 | 92.5 | False |
| IT | 6,000 | 6,000 | 0 | 100.0 | False |

## Data Quality and Error Handling

- Required column validation
- Missing financial data detection
- Numeric data type validation
- Division-by-zero handling
- JSON-compatible XCom serialization
- Downstream task execution prevention when validation fails
- Failure testing and successful pipeline recovery

## Automated Scheduling

The pipeline is configured to run Monday through Friday at 8:00 AM Eastern time using the following cron expression:

```text
0 8 * * 1-5
```

## Project Structure

```text
airflow-financial-reporting/
├── dags/
│   └── financial_reporting_dag.py
├── data/
│   └── departmental_expenses.csv
├── reports/
│   └── financial_report.csv
├── README.md
├── requirements.txt
└── .gitignore
```

## Lessons Learned

- Building and orchestrating an end-to-end ETL pipeline
- Managing task dependencies and XCom communication
- Troubleshooting JSON serialization errors
- Implementing automated financial data quality controls
- Testing pipeline failures and recovery
- Configuring automated scheduling using cron expressions
- Developing portable Python applications

## Future Enhancements

- Database integration
- Historical report retention
- Automated failure notifications
- Expanded financial metrics
- Power BI dashboard integration

## Project Limitations

This project uses simulated financial data and runs in a local Airflow environment. Reports are overwritten on each successful run. Scheduled execution requires the Airflow services to remain running.

## Author

Maria Grace Earlywine

Financial Management | Data Engineering | Financial Analytics | Automation