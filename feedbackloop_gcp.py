import os
from flask import Flask, request, jsonify
import pandas as pd
import json
import datetime
import redis
from redisgraph import Graph, Node, Edge
import uuid
import json
import time
from collections import Counter
import datetime
from datetime import datetime, timedelta
from dateutil.parser import parse
import boto3
from botocore.exceptions import NoCredentialsError, ClientError
import requests
import numpy as np
from collections import OrderedDict
from datetime import datetime
from sqlalchemy import create_engine
from google.cloud import bigquery, storage
from google.oauth2 import service_account
import logging
import psycopg2

# Initialize Flask app
app = Flask(__name__)

REDIS_HOST = os.environ.get('REDIS_HOST', 'localhost')
REDIS_PORT = 6379
REDIS_PASSWORD = os.environ.get('REDIS_PASSWORD', '')
GRAPH_NAME = 'nodes_finflowgraph'

# Set up Redis connection with password
redis_conn = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, password=REDIS_PASSWORD)
graph = Graph(GRAPH_NAME, redis_conn)

# Load configuration from a JSON file
try:
    with open("config_gcp.json", "r") as config_file:
        config_data = json.load(config_file)
except FileNotFoundError:
        print("Configuration file not found.")
        exit(1)
except json.JSONDecodeError:
        print("Error decoding JSON configuration file.")
        exit(1)

# Determine the cloud provider
CLOUD = config_data.get("cloud")

if not CLOUD:
    raise ValueError("Cloud provider is not specified in the configuration. Please set 'cloud_provider' to 'aws' or 'gcp'.")

CLOUD = CLOUD.lower()

# AWS Configuration
if CLOUD == "aws":
    AWS_ACCESS_KEY_ID = config_data["aws"]["aws_access_key_id"]
    AWS_SECRET_ACCESS_KEY = config_data["aws"]["aws_secret_access_key"]
    #AWS_SESSION_TOKEN = config_data["aws"]["aws_session_token"]
    REGION_NAME = config_data["aws"]["region_name"]
    BUCKET_NAME = config_data["aws"]["bucket_name"]

# GCP Configuration
elif CLOUD == "gcp":
    GCP_PROJECT_ID = config_data["gcp"]["project_id"]
    BUCKET_NAME = config_data["gcp"]["bucket_name"]
    GCS_CREDENTIALS = service_account.Credentials.from_service_account_info(config_data["gcp"]["credentials"])

else:
    raise ValueError(f"Unsupported cloud provider: {CLOUD}. Supported providers are 'aws' and 'gcp'.")



# PostgreSQL Configurations
try:
    POSTGRES_DB = config_data["postgres"]["db"]
    POSTGRES_USER = config_data["postgres"]["user"]
    POSTGRES_PASSWORD = config_data["postgres"]["password"]
    POSTGRES_HOST = config_data["postgres"]["host"]
    POSTGRES_PORT = config_data["postgres"]["port"]
except KeyError as e:
    print(f"Missing key in configuration data: {e}")
    exit(1)

# Initialize GCP clients with loaded credentials
storage_client = storage.Client(project=GCP_PROJECT_ID, credentials=GCS_CREDENTIALS)
client = bigquery.Client(project=GCP_PROJECT_ID, credentials=GCS_CREDENTIALS)

# Add more code here to continue the script execution
logging.info("Script executed successfully.")


def run_bigquery_query(project_id, dataset_id, query):
    """
    Query BigQuery and return results as DataFrame.
    """
    try:
        client = bigquery.Client(project=PROJECT_ID, credentials=GCS_CREDENTIALS)
        GCS_CREDENTIALS = service_account.Credentials.from_service_account_info(config_data["gcp"]["credentials"])
        PROJECT_ID = os.environ.get('GCP_PROJECT_ID', GCP_PROJECT_ID)
        print("BigQuery client initialized successfully.")

        # Configure query job
        job_config = bigquery.QueryJobConfig(
            use_query_cache=True,
            labels={'source': 'python_client'}
        )

        # Start query job
        query_job = client.query(query, job_config=job_config, retry=retry.Retry(deadline=300))

        # Wait for query completion
        results = query_job.result(timeout=300)

        # Convert to DataFrame
        df = results.to_dataframe()
        
        print(f"Query processed {query_job.total_bytes_processed} bytes")
        print(f"Query billed {query_job.total_bytes_billed/(1024*1024*1024):.2f} GB")
        
        return df

    except Exception as e:
        print(f"Error executing query: {e}")
        if 'query_job' in locals() and query_job.errors:
            for error in query_job.errors:
                print(f"BigQuery error: {error['message']}")
        return None

def upload_file_to_gcs(file_name, bucket_name, gcs_file_path):
    #client = storage.Client()
    bucket = storage_client.get_bucket(bucket_name)
    blob = bucket.blob(gcs_file_path)
    try:
        blob.upload_from_filename(file_name)
        print("Upload Successful")
        return True
    except FileNotFoundError:
        print("The file was not found")
        return False
    except Exception as e:
        print(f"An unexpected error occurred: {e}")
        return False
    

def safe_parse_datetime(datetime_str):
    """
    Safely parse a datetime string into a datetime object.
    Tries multiple formats and removes any unwanted characters (e.g., extra slashes or backslashes).
    Returns None if parsing fails.
    """
    if not datetime_str:
        return None

    # Clean up the string by removing extra backslashes and quotes
    cleaned_datetime_str = datetime_str.replace("\\", "").replace('"', "")

    # List of potential datetime formats to try
    datetime_formats = [
        "%Y-%m-%dT%H:%M:%S.%f",  # ISO 8601 with microseconds
        "%Y-%m-%dT%H:%M:%S",     # ISO 8601 without microseconds
        "%Y-%m-%d %H:%M:%S",     # Space-separated date and time
        "%Y-%m-%d",              # Date only
    ]

    # Try parsing using each format in the list
    for fmt in datetime_formats:
        try:
            return datetime.strptime(cleaned_datetime_str, fmt)
        except ValueError:
            continue

    # If none of the formats work, return None
    return None

def get_compliance_scores(borrower_gstin, trader_gstin):
    """
    Fetches the compliance scores for a given borrower and trader GSTINs from the Redis graph.
    """
    query = f"""
    MATCH (p)-[r:OUTBOUND]->(c)
    WHERE p.gstin = '{borrower_gstin}' AND c.gstin = '{trader_gstin}'
    RETURN r.ptgstinscore, r.ctinscore
    """
    result = graph.query(query)
    if result.result_set:
        borrower_compliance_score, trader_compliance_score = result.result_set[0]
        return borrower_compliance_score, trader_compliance_score
    else:
        return None, None
    
def fetch_data(borrower_gstin, trader_gstin):
    """
    Fetch GST data for a given borrower and trader GSTIN pair from the Redis graph.
    """
    query = f"""
MATCH (p {{ gstin: '{borrower_gstin}' }})-[r:OUTBOUND]->(c {{ gstin: '{trader_gstin}' }})
RETURN 
    r.avginvoiceamount, 
    r.numberofinvoices, 
    r.`1_3_months`, 
    r.`2_3_months`, 
    r.`3_3_months`, 
    r.`4_3_months`, 
    r.invoice_to_cashflow_ema,
    r.opvin,
    r.recentdate,
    r.source
"""
    result = graph.query(query)
    if result.result_set:
        data = result.result_set[0]
        recent_date_str = data[8]
        recent_date = safe_parse_datetime(recent_date_str) if recent_date_str else None
        print(data)
        print("Recent Date:", recent_date)
        return {
            "average_invoice_amount": data[0],
            "invoice_frequency": data[1],
            "recency_invoice_data": {
                "1_3_months": data[2],
                "2_3_months": data[3],
                "3_3_months": data[4],
                "4_3_months": data[5],
            },
            "recent_ema": data[6],
            "operational_vintage": data[7],
            "recent_date": data[8],
            "source": data[9]
        }
    else:
        return None
    
def calculate_vintage_score(operational_vintage):
    # Convert operational_vintage to a float (or int if appropriate)
    try:
        operational_vintage = float(operational_vintage)
    except ValueError:
        print(f"Error: Cannot convert operational_vintage '{operational_vintage}' to a numeric type.")
        return 0  # or some appropriate default value

    if operational_vintage <= 24:
        vintage_score = (operational_vintage / 24) * 25  # Score between 0-25 for 0-24 months
    elif operational_vintage <= 48:
        vintage_score = 25 + ((operational_vintage - 24) / (48 - 24)) * 25  # Score between 25-50 for 25-48 months
    elif operational_vintage <= 72:
        vintage_score = 50 + ((operational_vintage - 48) / (72 - 48)) * 25  # Score between 50-75 for 49-72 months
    else:
        vintage_score = 100  # Score between 75-100 for 73+ months

    return max(0, min(vintage_score, 100))  # Ensure the score is between 0 and 100

def get_disbursement_and_repayment_history(borrower_gst):
    
    # First Query: Fetch Disbursement Records
    disbursement_query = f"""
    SELECT 
        finance_request.id AS finance_request_id,
        finance_request.finance_request_ulid_id,
        finance_request.finance_request_ref_no,
        finance_request.request_amount,
        finance_request.request_date,
        finance_request.currency AS finance_request_currency,
        finance_request.request_status AS finance_request_status,
        finance_request.due_date AS finance_request_due_date,
        finance_request.gst_consent AS finance_request_gst_consent,
        finance_request.anchortrader_id AS finance_request_anchortrader_id,
        finance_request.tradechannel_id AS finance_request_tradechannel_id,
        request_offer.term AS request_offer_term,
        disbursement.id AS disbursement_id,
        disbursement.disbursement_ulid_id,
        disbursement.disbursement_ref_no,
        disbursement.accepted_offer_ulid_id AS disbursement_accepted_offer_ulid_id,
        disbursement.placed_offer_ulid_id AS disbursement_placed_offer_ulid_id,
        disbursement.req_off_ulid_id AS disbursement_req_off_ulid_id,
        disbursement.offer_accepted_date AS disbursement_offer_accepted_date,
        disbursement.dbmt_req_amount AS disbursement_request_amount,
        disbursement.currency AS disbursement_currency,
        disbursement.dbmt_request_date AS disbursement_request_date,
        disbursement.dbmt_due_date AS disbursement_due_date,
        disbursement.dbmt_date_time AS disbursement_date_time,
        disbursement.dbmt_received_date AS disbursement_received_date,
        disbursement.dbmt_status AS disbursement_status,
        disbursement.amount_to_be_disbursed AS disbursement_amount_to_be_disbursed,
        disbursement.disbursed_amount AS disbursement_disbursed_amount,
        disbursement.disbursement_received_amt AS disbursement_received_amount,
        disbursement.record_status AS disbursement_record_status
    FROM 
        cbapisv2.finance_request AS finance_request
    INNER JOIN 
        cbapisv2.request_offer AS request_offer 
        ON finance_request.id = request_offer.financerequest_id
    INNER JOIN 
        cbapisv2.placed_offer AS placed_offer 
        ON request_offer.id = placed_offer.requestoffer_id
    INNER JOIN 
        cbapisv2.accepted_offer AS accepted_offer 
        ON placed_offer.id = accepted_offer.placed_offer_id
    INNER JOIN 
        cbapisv2.disbursement AS disbursement 
        ON accepted_offer.id = disbursement.accepted_offer_id
    INNER JOIN 
        cbapisv2.anchor_trader AS anchor_trader 
        ON finance_request.anchortrader_id = anchor_trader.id
    WHERE 
        anchor_trader.anchor_trader_gst = @borrower_gst
"""

    # Second Query: Fetch Repayment Records
    repayment_query = f"""
    SELECT 
        finance_request.id AS finance_request_id,
        request_offer.term AS request_offer_term,
        disbursement.id AS disbursement_id,
        disbursement.dbmt_date_time AS disbursement_date_time,
        repayment.id AS repayment_id,
        repayment.repayment_date AS repayment_date,
        repayment.repayment_received_date AS repayment_received_date,
        repayment.repayment_amount AS repayment_amount,
        repayment.total_repayment_amount AS repayment_total_repayment_amount,
        repayment.amt_to_be_repayed AS repayment_amount_to_be_repaid,
        repayment.repayment_amt_received AS repayment_amount_received,
        repayment.record_status AS repayment_record_status
    FROM 
        cbapisv2.finance_request AS finance_request
    INNER JOIN 
        cbapisv2.request_offer AS request_offer 
        ON finance_request.id = request_offer.financerequest_id
    INNER JOIN 
        cbapisv2.placed_offer AS placed_offer 
        ON request_offer.id = placed_offer.requestoffer_id
    INNER JOIN 
        cbapisv2.accepted_offer AS accepted_offer 
        ON placed_offer.id = accepted_offer.placed_offer_id
    INNER JOIN 
        cbapisv2.disbursement AS disbursement 
        ON accepted_offer.id = disbursement.accepted_offer_id
    INNER JOIN 
        cbapisv2.repayment AS repayment 
        ON accepted_offer.id = repayment.acceptedoffer_id
    INNER JOIN 
        cbapisv2.anchor_trader AS anchor_trader 
        ON finance_request.anchortrader_id = anchor_trader.id
    WHERE 
        anchor_trader.anchor_trader_gst = @borrower_gst
"""

    # Set query parameters
    query_params = [
        bigquery.ScalarQueryParameter("borrower_gst", "STRING", borrower_gst)
    ]

    # Execute queries using BigQuery client
    disbursement_job = client.query(disbursement_query, job_config=bigquery.QueryJobConfig(query_parameters=query_params))
    repayment_job = client.query(repayment_query, job_config=bigquery.QueryJobConfig(query_parameters=query_params))

    # Convert results to pandas DataFrames
    disbursement_data = disbursement_job.to_dataframe()
    repayment_data = repayment_job.to_dataframe()

    # Initialize repayment status
    disbursement_data['repayment_status'] = 'Pending'  # Default to pending

    current_date = datetime.now().date()

    for idx, disbursement_row in disbursement_data.iterrows():
        finance_request_id = disbursement_row['finance_request_id']
        disbursement_date = disbursement_row['disbursement_date_time'].date()
        request_offer_term = disbursement_row['request_offer_term']
        expected_repayment_date = disbursement_date + timedelta(days=int(request_offer_term))
        
        repayment_row = repayment_data[repayment_data['finance_request_id'] == finance_request_id]

        if not repayment_row.empty:
            repayment_received_date = repayment_row.iloc[0]['repayment_date'].date() if pd.notnull(repayment_row.iloc[0]['repayment_date']) else None
            
            if repayment_received_date is None:
                disbursement_data.at[idx, 'repayment_status'] = 'Pending'
            elif repayment_received_date <= expected_repayment_date:
                disbursement_data.at[idx, 'repayment_status'] = 'Timely'
            else:
                disbursement_data.at[idx, 'repayment_status'] = 'Untimely'
                disbursement_data.at[idx, 'days_delayed'] = (repayment_received_date - expected_repayment_date).days
        else:
            if current_date > expected_repayment_date:
                disbursement_data.at[idx, 'repayment_status'] = 'Untimely'
                disbursement_data.at[idx, 'days_delayed'] = (current_date - expected_repayment_date).days

    # Determine counts of timely and untimely repayments, ignoring pending repayments
    timely_repayments = disbursement_data[disbursement_data['repayment_status'] == 'Timely'].shape[0]
    untimely_repayments = disbursement_data[disbursement_data['repayment_status'] == 'Untimely'].shape[0]

    # Logic to determine the final result based on the counts
    if timely_repayments > untimely_repayments:
        timely_repayment_majority = True
    elif untimely_repayments > timely_repayments:
        timely_repayment_majority = False
    else:
        # If counts are equal or no timely/untimely repayments, consider as False
        timely_repayment_majority = False

    # Print the counts and result for better debugging
    print("Timely Repayments:", timely_repayments)
    print("Untimely Repayments:", untimely_repayments)
    print("Timely Repayment Majority:", timely_repayment_majority)

    # Print disbursement data with repayment status
    print("Disbursement Data with Repayment Status:")
    print(disbursement_data)

    return timely_repayment_majority, disbursement_data


    
repayment_boosts = config_data.get("repayment_boosts", {})
on_time_repayment_boosts = repayment_boosts.get("on_time_repayment", {})
revenue_based_boosting = repayment_boosts.get("revenue_based_boosting", {})
    

def apply_on_time_repayment_boost(base_score, repayment_history):
    """
    Adjusts the base score based on the number of consecutive on-time repayments.
    """
    consecutive_timely_repayments = 0

    for repayment in repayment_history:
        if repayment["repayment_status"] == "Timely":
            consecutive_timely_repayments += 1
    if consecutive_timely_repayments == 1:
        boost = on_time_repayment_boosts.get("iteration_1", 0.05)
        base_score *= (1 + boost)
        print(f"Transaction {consecutive_timely_repayments}: 5% boost applied. New score: {base_score:.2f}")
    elif consecutive_timely_repayments == 2:
        boost = on_time_repayment_boosts.get("iteration_2", 0.1)
        base_score *= (1 + boost)
        print(f"Transaction {consecutive_timely_repayments}: 10% boost applied. New score: {base_score:.2f}")
    elif consecutive_timely_repayments >= 3:
        boost = on_time_repayment_boosts.get("iteration_3", 0.15)
        base_score *= (1 + boost)
        print(f"Transaction {consecutive_timely_repayments}: 15% boost applied. New score: {base_score:.2f}")

    return round(base_score, 2)

def apply_revenue_based_boost(base_score, repayment_amount, turnover, repayment_history):
    """
    Adjusts the base score based on the customer's turnover and repayment history.
    """
    if len(repayment_history) < revenue_based_boosting.get("consecutive_transactions_required", 5):
        return base_score  # Do not apply any boost if the consistency requirement is not met

    if repayment_amount >= 0.1 * turnover:
        boost = revenue_based_boosting.get("turnover_percentage_10", 0.25)
    elif repayment_amount >= 0.05 * turnover:
        boost = revenue_based_boosting.get("turnover_percentage_5", 0.2)
    else:
        boost = 0

    base_score *= (1 + boost)
    return round(base_score, 2)

def apply_delay_penalties(base_score, repayment_history):
    """
    Applies penalties to the base score based on repayment delays.
    Only applies penalties for delays that exceed the grace period.
    """
    grace_period_days = 3
    penalty_7_days = 0.20
    penalty_14_days = 0.40
    penalty_21_days = 0.50

    penalties_applied = False

    for repayment in repayment_history:
        if repayment["repayment_status"] == "Untimely":
            days_delayed = repayment.get("days_delayed", 0)

            if days_delayed > grace_period_days:
                penalties_applied = True
                if days_delayed <= 7:
                    base_score *= (1 - penalty_7_days)
                    print(f"Penalty for delay of {days_delayed} days: {penalty_7_days * 100}% applied. New score: {base_score:.2f}")
                elif days_delayed <= 14:
                    base_score *= (1 - penalty_14_days)
                    print(f"Penalty for delay of {days_delayed} days: {penalty_14_days * 100}% applied. New score: {base_score:.2f}")
                elif days_delayed <= 21:
                    base_score *= (1 - penalty_21_days)
                    print(f"Penalty for delay of {days_delayed} days: {penalty_21_days * 100}% applied. New score: {base_score:.2f}")
                elif days_delayed > 21:
                    base_score *= 0.0
                    print(f"Penalty for delay over 21 days: 100% penalty applied. New score: {base_score:.2f}")
                break  # Apply penalty for the first untimely repayment exceeding grace period

    if not penalties_applied:
        print("No penalties applied.")

    return round(base_score, 2)

def load_config1(filename):
    with open(filename, 'r') as file:
        return json.load(file)

@app.route('/compute_credit_score', methods=['POST'])
def compute_credit_score_api():
    data = request.json
    invoice_data = data.get('invoice_data', {})
    additional_metrics_input = data.get('additional_metrics', {})
    errors = []
    transaction_uuid = str(uuid.uuid4())
    request_dttm = datetime.now()
    timestamp_str = request_dttm.strftime('%Y-%m-%d %H:%M:%S')
    detailed_insights=[]
    # Calculate expiry_dttm by adding 48 hours
    expiry_dttm = request_dttm + timedelta(hours=48)
    expiry_dttm_str = expiry_dttm.strftime('%Y-%m-%d %H:%M:%S')

    transaction_log_entry = {
        transaction_uuid: {
            "request_dttm": timestamp_str,  # set the timestamp immediately
        }
    }
    # Load configurations
    combined_config = load_config1('config_weights.json')
    weights = combined_config['base_weights']
    recency_weights = combined_config['recency_weights']
    additional_weights = combined_config['additional_weights']
    overall_weight = combined_config['additional_overall_weight']['overall_weight']
    repayment_boosts = combined_config.get("repayment_boosts", {})
    on_time_repayment_boosts = repayment_boosts.get("on_time_repayment", {})
    revenue_based_boosting = repayment_boosts.get("revenue_based_boosting", {})

    # Check for empty strings or None values
    if not invoice_data.get('borrower_gst'):
        errors.append("Please enter the value for 'Borrower GST'.")

    if not invoice_data.get('trader_gst'):
        errors.append("Please enter the value for 'Trader GST'.")

    # Check if 'current_invoice_amount' is present, not None, and is a number
    if 'current_invoice_amount' not in invoice_data or invoice_data['current_invoice_amount'] is None:
        errors.append("Please provide 'Current Invoice Amount'.")
    else:
        try:
            # Check if it's a valid number (also catches empty strings)
            current_invoice_amount = float(invoice_data['current_invoice_amount'])
            
            # Check if the number is positive
            if current_invoice_amount <= 0:
                errors.append("Please provide a positive value for 'Current Invoice Amount'.")

            # Check if the number is an integer (no decimal part)
            if not current_invoice_amount.is_integer():
                errors.append("The 'Current Invoice Amount' should be a whole number without decimal places.")

        except ValueError:
            errors.append("Please provide a valid number for 'Current Invoice Amount'.")

    # Check if there were any errors and return them
    if errors:
        return jsonify({"errors": errors}), 400

    borrower_gst = invoice_data['borrower_gst']
    trader_gst = invoice_data['trader_gst']

    # Fetch total number of finance requests for the anchor trader from PostgreSQL
    engine = create_engine(f'postgresql://{POSTGRES_USER}:{POSTGRES_PASSWORD}@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}')
    finance_query = """
    SELECT
        anchor_trader.anchor_trader_gst,
        COUNT(finance_request.request_status) AS request_processed_count,
        SUM(CAST(REPLACE(CAST(finance_request.request_amount AS TEXT), ',', '') AS NUMERIC)) AS total_requested_amount
    FROM
        cbapisv2.finance_request AS finance_request
    FULL JOIN
        cbapisv2.anchor_trader AS anchor_trader
    ON
        finance_request.anchortrader_id = anchor_trader.id
    WHERE
        anchor_trader.anchor_trader_gst = %(borrower_gst)s

        AND finance_request.request_status = 'REQUEST_PROCESSED'
    GROUP BY
        anchor_trader.anchor_trader_gst
"""
    try:
        # Use pandas to execute the query directly
        params = {'borrower_gst': borrower_gst}
        finance_result = pd.read_sql_query(finance_query, engine, params=params)
        print("finance_result", finance_result)
    except Exception as e:
        print(f"Error executing finance query: {e}")
        return jsonify({"error": "Failed to fetch finance data"}), 500
    # job_config = bigquery.QueryJobConfig(
    #     query_parameters=[
    #         bigquery.ScalarQueryParameter("borrower_gst", "STRING", borrower_gst)
    #     ]
    # )

    # query_job = client.query(finance_query, job_config=job_config)
    # finance_result = query_job.to_dataframe()
    # print("finance_result", finance_result)

    # Check if request_processed_count exceeds 3
    if not finance_result.empty and finance_result.iloc[0]['request_processed_count'] >= 3:
        message= "Couldn't process the request as the borrower reached the max limit of finance requests."
        return jsonify( {
                        "message": message,
                        "request_id": transaction_uuid,
                        "request_dttm": timestamp_str,}), 400
    
    temp_borrower_gst =  borrower_gst.lower()
    # Fetch total turnover of the company from the Redis graph
    turnover_query = f"""
    MATCH (p {{gstin: '{temp_borrower_gst}'}})-[r:OUTBOUND]->(c)
    RETURN p.total_turn_over
    """
    turnover_result = graph.query(turnover_query)

    if not turnover_result or len(turnover_result.result_set) == 0 or not turnover_result.result_set[0][0]:
        print(f"Warning: Turnover data for borrower GSTIN '{borrower_gst}' not found. Proceeding with default value.")
        turnover = "Not found"
    else:
        turnover = turnover_result.result_set[0][0]
        print(f"Total Turnover: {turnover}")

    if turnover == "Not found":
        print("Total turnover not found, skipping turnover-based validation.")
    else:
        # Proceed with turnover-based validation
        pass

    # Check if the turnover result is valid
    if not turnover_result.result_set or not turnover_result.result_set[0][0]:
        total_turnover = None
        print(f"Warning: Turnover data for borrower GSTIN '{borrower_gst}' not found. Proceeding with default value.")
    else:
        total_val_json = turnover_result.result_set[0][0]
        print("Total Val JSON:", total_val_json)
        
        # Extract the value for FY 2023-2024 (if total_val_json exists)
        total_turnover = None
        for item in total_val_json:
            if item[0] == 'FY 2023-2024':
                total_turnover = float(item[1])
                break

    print("Total Turnover:", total_turnover if total_turnover else "Not found")

    if not finance_result.empty and finance_result.iloc[0]['total_requested_amount'] >= 0.3 * total_turnover:
        message= "Couldn't process the request as the borrower reached the max limit for finance."
        return jsonify( {
                        "message": message,
                        "request_id": transaction_uuid,
                        "request_dttm": timestamp_str,}), 400
    
     # Check if turnover data is found before performing operations
    if total_turnover is not None:
        # Perform the comparison only if total_turnover is available
        if current_invoice_amount >= 0.3 * total_turnover:
            message = "Couldn't process the request as the current invoice amount exceeds allowable limit."
            return jsonify({
                "message": message,
                "request_id": transaction_uuid,
                "request_dttm": timestamp_str
            }), 400
    else:
        # Print or log that turnover was not found and skip the turnover-related validation
        print("Total turnover not found, skipping turnover-based validation.")

    # Fetch compliance scores from Redis graph
    borrower_compliance_score, trader_compliance_score = get_compliance_scores(borrower_gst, trader_gst)

    

    if borrower_compliance_score is None or borrower_compliance_score == 0:
        message = f"No data found or failed to retrieve data for : {borrower_gst}."
        response = {
            "message": message,
            "request_id": transaction_uuid,
            "request_dttm": timestamp_str,  
            "expiry_dttm": expiry_dttm_str
        }
        return jsonify(response), 400

    if trader_compliance_score is None or trader_compliance_score == 0:
        message = f"No data found or failed to retrieve data for : {trader_gst}."
        response = {
            "message": message,
            "request_id": transaction_uuid,
            "request_dttm": timestamp_str,  
            "expiry_dttm": expiry_dttm_str
        }
        return jsonify(response), 400

    # Check the compliance scores before proceeding
    if borrower_compliance_score < 7 or trader_compliance_score < 7:
        # One of the compliance scores is below 7, return an error message
        low_scores = []
        if borrower_compliance_score < 7:
            low_scores.append(f"Borrower : {borrower_compliance_score}")
        if trader_compliance_score < 7:
            low_scores.append(f"Trader : {trader_compliance_score}")
        
        message = "Cannot calculate credit score due to low compliance score of " + ", ".join(low_scores)
        response = {
            "message": message,
            "request_id": transaction_uuid,
            "request_dttm": timestamp_str,  
            "expiry_dttm": expiry_dttm_str
        }
        return jsonify(response), 400  # 400 Bad Request or 422 Unprocessable Entity would be suitable here
    
    else:
        # Assuming borrower_gst is defined
        metric_data = fetch_data(borrower_gst, trader_gst)
        recent_date_str = metric_data["recent_date"]
        recent_date = safe_parse_datetime(recent_date_str) if recent_date_str else None
        print("Recent Date:", recent_date)

            # Validate that the recent date is not older than 45 days
        if recent_date:
            current_date = datetime.now()
            days_diff = (current_date - recent_date).days

            if days_diff > 45:
                message = f"Couldn't process the request as the recent date of invoice is older than 45 days."
                return jsonify({
                    "message": message,
                    "request_id": transaction_uuid,
                    "request_dttm": timestamp_str
                }), 400
        else:
            return jsonify({"message": "Recent date is missing or invalid in the data fetched from Redis."}), 400

        current_date = datetime.now()

        # Use Tally data
        invoice_frequency = int(metric_data["invoice_frequency"])
        average_invoice_amount = float(metric_data["average_invoice_amount"])
        recency_invoice_data = metric_data["recency_invoice_data"]
        recent_ema = float(metric_data["recent_ema"])
        operational_vintage = int(metric_data["operational_vintage"])
        source = metric_data["source"]
        print("Chosen data:", source)
        
        # Check GST consent date if the chosen data source is GST
        engine = create_engine(f'postgresql://{POSTGRES_USER}:{POSTGRES_PASSWORD}@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}')
        if source == "GST":
            consent_query = f"""
                SELECT * 
                FROM  `ingestion.v_dq_metrics_timeliness` 
                WHERE metric_type = 'GSTR1B2B' AND val = @borrower_gst
                ORDER BY max DESC
                LIMIT 1;
            """
            consent_result = pd.read_sql_query(consent_query, engine)
            print("consent_result",consent_result)
            if not consent_result.empty:
                metric_value_str = consent_result.iloc[0]['metric_value']
                try:
                    metric_value_date = parse(metric_value_str)
                    if (current_date - metric_value_date).days > 45:
                        message= "Couldn't process the request as the GST consent date is older than 45 days."
                        return jsonify( {
                        "message": message,
                        "request_id": transaction_uuid,
                        "request_dttm": timestamp_str,}), 400
                except (ValueError, TypeError):
                    return jsonify({"message": "Invalid GST consent date format."}), 400
        
        # Check Tally consent date if the chosen data source is Tally
        if source == "tally":
            consent_query = f"""
            SELECT * 
            FROM `ingestion.v_dq_metrics_timeliness`
            WHERE source = 'tally' 
            AND val = @borrower_gst
            AND max <= CURRENT_DATE
            ORDER BY max DESC
            LIMIT 1;
            """
            consent_result = pd.read_sql_query(consent_query, engine)
            print("consent_result",consent_result)
            if not consent_result.empty:
                metric_value_str = consent_result.iloc[0]['metric_value']
                try:
                    metric_value_date = parse(metric_value_str)
                    if (current_date - metric_value_date).days > 10:
                        message= "Couldn't process the request as the Tally data is older than 10 days."
                        return jsonify( {
                        "message": message,
                        "request_id": transaction_uuid,
                        "request_dttm": timestamp_str,}), 400
                except (ValueError, TypeError):
                    return jsonify({"message": "Invalid Tally consent date format."}), 400
                
        ##static Metrics Assignments
        static_metrics = {
            "current_invoice_amount": invoice_data.get('current_invoice_amount'),  # Directly taken from input
            "average_invoice_amount": average_invoice_amount,  
            "invoice_frequency": invoice_frequency,
            "borrower_tax_compliance_score": borrower_compliance_score,
            "trader_tax_compliance_score": trader_compliance_score,
            "operational_vintage": operational_vintage  
        }
        print(static_metrics)
        
        # Use the most recent EMA value instead of the mean for "Invoice to Cash Flow"
        average_scores = {
            "invoice_to_cash_flow": recent_ema,  # Updated to use EMA       
        }
        
        # Normalize Invoice Frequency (higher is better)
        normalized_static_metrics = {"invoice_frequency": static_metrics["invoice_frequency"]}
        # Situation 1: Value is a string and needs to be converted to float.
        average_invoice_amount = static_metrics["average_invoice_amount"]
        try:
            current_invoice_amount = float(static_metrics["current_invoice_amount"])
            static_metrics["current_invoice_amount"] = current_invoice_amount  # update the dictionary
        except ValueError:
            print("Error: Current Invoice Amount is not a number.")
            current_invoice_amount = 0  # or some other appropriate default

        # Convert the 'Average Invoice Amount' to float and update in the dictionary
        try:
            average_invoice_amount = static_metrics["average_invoice_amount"]
            if isinstance(average_invoice_amount, pd.Series):
                average_invoice_amount = average_invoice_amount.iloc[0]

            average_invoice_amount = float(average_invoice_amount)
            static_metrics["average_invoice_amount"] = average_invoice_amount  # update the dictionary
        except ValueError:
            print("Error: Average Invoice Amount is not a number.")
            average_invoice_amount = 0  # or some other appropriate default

        # Now use the local variables for comparison, not the ones from the dictionary
        if current_invoice_amount > average_invoice_amount:
            detailed_insights.append("The invoice amount for this transaction is notably higher than the historical average, suggesting an unusually large deal.")

        # Now, you can perform the division. It's a good idea to use a try-except block here to catch any potential issues
        # with the division operation itself.
        try:
            if average_invoice_amount == 0:
                normalized_static_metrics["current_invoice_amount"] = 0
            else:
                invoice_ratio = static_metrics["current_invoice_amount"] / average_invoice_amount

                # Process invoice_ratio based on its value
                if invoice_ratio < 1:
                    normalized_static_metrics["current_invoice_amount"] = 100 + (1 - invoice_ratio) * 100
                elif invoice_ratio == 1:
                    normalized_static_metrics["current_invoice_amount"] = 100
                else:
                    normalized_static_metrics["current_invoice_amount"] = 100 - (invoice_ratio - 1) * 100
        except Exception as e:
            print(f"An error occurred: {e}")
            raise  # Re-raise the exception

        print("normalized current invoice", normalized_static_metrics["current_invoice_amount"])

        # Normalize Tax Compliance Scores
        normalized_static_metrics["borrower_tax_compliance_score"] = static_metrics["borrower_tax_compliance_score"] * 10
        normalized_static_metrics["trader_tax_compliance_score"] = static_metrics["trader_tax_compliance_score"] * 10
        print("normalized_static_borrower_tax_compliance_score", normalized_static_metrics["borrower_tax_compliance_score"])
        print("normalized_static_trader_tax_compliance_score", normalized_static_metrics["trader_tax_compliance_score"])

        print("recency invoice: ", recency_invoice_data) 
        # Now, calculate the recency_score using the formula you've provided.
        recency_score = 0
        for period in recency_invoice_data:
            try:
                period_value = float(recency_invoice_data[period])
                weight = recency_weights[period]
                recency_score += period_value * weight
            except ValueError:
                # Handle the case where conversion fails
                print(f"Could not convert recency_invoice_data[{period}]='{recency_invoice_data[period]}' to float.")

        static_metrics["recency_score"] = recency_score       
        normalized_static_metrics["recency_score"] = recency_score
        print(f"normalized recency_score: {recency_score}")

        
    # Call the function to calculate the Operational Vintage score
        operational_vintage = static_metrics["operational_vintage"]
        vintage_score = calculate_vintage_score(operational_vintage)
        normalized_static_metrics["operational_vintage"] = vintage_score

        # Compute the weighted scores
        all_normalized_values = {**average_scores, **normalized_static_metrics}
        print("all_normalized_values", all_normalized_values)
        capped_weighted_scores = {}
        for metric, weight in weights.items():
            # Calculate the weighted value for the metric
            weighted_value = all_normalized_values.get(metric, 0) * weight
            
            # Apply capping based on the specified range
            if metric == "invoice_to_cash_flow":
                capped_value = weighted_value  # Keep the value unchanged
            elif metric == "current_invoice_amount":
                # Check if the average invoice amount is 0, and apply -20 cap directly
                if static_metrics["average_invoice_amount"] == 0:
                    capped_value = -20  # Directly cap to -20 if average invoice amount is 0
                else:
                    # For 'current_invoice_amount', cap between the specified range (-20 to 20)
                    min_value = -20  # Minimum value based on the weight
                    max_value = 20   # Maximum value based on the weight
                    capped_value = min(max(weighted_value, min_value), max_value)
            else:
                max_value = weight * 100  # Maximum value based on the weight
                capped_value = min(max(weighted_value, 0), max_value)  # Cap the value between 0 and max_value
            # Update the capped weighted scores dictionary with the capped value
            capped_weighted_scores[metric] = capped_value
            print(f"capped_value for {metric}: {capped_value}")
        base_score = sum(capped_weighted_scores.values())
        data_source_weight = weights.get("data_source", 0)  # This weight is directly added, no multiplication needed
        base_score += data_source_weight
        base_score = max(min(base_score, 100), 0)
        base_score = round(base_score, 2)
        
        print(base_score, "base_score")
        # Get the repayment history
        # Get the repayment history
        timely_repayment_majority, disbursement_data = get_disbursement_and_repayment_history(borrower_gst)
        repayment_history = disbursement_data.to_dict("records")

        # Step 1: Start with the initial base score
        initial_base_score = base_score
        print("Initial base score:", initial_base_score)

        # Step 2: Apply boost for timely repayments
        boosted_base_score = apply_on_time_repayment_boost(initial_base_score, repayment_history)
        print("Boosted base score after applying boost for timely repayments:", boosted_base_score)

        # Step 3: Apply delay penalties based on repayment history
        penalized_base_score = apply_delay_penalties(boosted_base_score, repayment_history)
        print("Penalized base score after applying penalties for untimely repayments:", penalized_base_score)

        # Step 4: Apply revenue-based boosting if applicable
        final_base_score = apply_revenue_based_boost(penalized_base_score, current_invoice_amount, total_turnover, repayment_history)
        print("Final base score after applying revenue-based boosting:", final_base_score)

        # Final credit score calculation
        final_score = final_base_score
        final_score = min(max(final_score, 0), 100)  # Ensure the score is between 0 and 100
        print(f"Final Credit Score: {final_score:.2f}")

        # Continue with the rest of the processing...



        additional_metrics = {
            "grn_present": additional_metrics_input.get('grn_present', False),
            "e_invoice_present": additional_metrics_input.get('e_invoice_present', False),
            "e_way_bill_present": additional_metrics_input.get('e_way_bill_present', False),
            "trader_partner_confirmation": additional_metrics_input.get('trader_partner_confirmation', False)
        }
        # Calculate the sum of weights for the present additional metrics
        metric_total = sum(additional_weights[metric] for metric, present in additional_metrics.items() if present)
        print(metric_total, "metric_total")
        # Calculate 25% of this sum and then multiply it with the base score for enhancement total
        enhancement_factor = overall_weight * metric_total  # This is the percentage to apply to the base score
        print(enhancement_factor, "enhancement_factor")
        enhancement_total = enhancement_factor * base_score
        print(enhancement_total, "enhancement_total")

        # Calculate final score and cap it at 100
        final_score = final_base_score + enhancement_total
        final_score = min(final_score, 100) 
        # Round the final_score to 2 decimal places
        final_score = round(final_score, 2)
        # Calculate the impact of each metric on the final score
        if final_score > 0:
            metric_impact = {metric: value / final_score for metric, value in capped_weighted_scores.items()}
        else:
            # If final_score is 0, set all metric impacts to 0 to avoid division by zero
            metric_impact = {metric: 0 for metric, value in capped_weighted_scores.items()}
        major_contributors = metric_impact.items()
        # Output
        print(f"Credit Score: {final_score:.2f}")
        print("\nMetric Contributions:")
        formatted_metric_contributions = {}
        for metric, impact in metric_impact.items():
            # Format the contribution as a string with a percentage
            contribution = f"{impact*100:.2f}%"
            formatted_metric_contributions[metric] = contribution
            print(formatted_metric_contributions)
        detailed_insights = []
        if static_metrics["current_invoice_amount"] > static_metrics["average_invoice_amount"]:
            detailed_insights.append("The invoice amount for this transaction is notably higher than the historical average, suggesting an unusually large deal.")
        
        # Recent Invoice Activity
        recency_values_sum = sum(float(value) for value in recency_invoice_data.values() if value.isdigit())
        if float(recency_invoice_data["1_3_months"]) > recency_values_sum / 2:
            detailed_insights.append("There's been an unusually high number of transactions in the last 3 months, indicating increased recent activity.")
        
        # Operational Vintage
        if static_metrics["operational_vintage"] < 12:
            detailed_insights.append("The company is relatively new, having been operational for less than a year.")
        
        
        # Insights dictionary with conditions and messages for each metric
        insights = {
            "current_invoice_amount": {
                "positive": "The transaction size aligns favorably with our expectations based on historical trends.",
                "negative": "The transaction size deviates from typical patterns, suggesting potential irregularities.",
                "condition": lambda metrics: metrics["current_invoice_amount"] <= metrics["average_invoice_amount"]
            },
            "invoice_frequency": {
                "positive": "Regular transactions between the parties indicate a robust business relationship.",
                "negative": "Infrequent transactions may suggest sporadic or inconsistent business dealings.",
                "condition": lambda metrics: metrics["invoice_frequency"] > 5
            },
            "borrower_tax_compliance_score": {
                "positive": "The borrower showcases commendable financial discipline and compliance.",
                "negative": "The borrower's financial practices raise potential concerns.",
                "condition": lambda metrics: metrics["borrower_tax_compliance_score"] > 7
            },
            "trader_tax_compliance_score": {
                "positive": "The trader involved has a commendable track record of financial responsibility.",
                "negative": "The trader's financial practices may warrant closer scrutiny.",
                "condition": lambda metrics: metrics["trader_tax_compliance_score"] > 7
            },
            "recency_score": {
                "positive": "Recent transaction activities suggest a growth trajectory or a significant business engagement.",
                "negative": "A potential inconsistency or irregularity is indicated by recent transaction patterns.",
                "condition": lambda metrics: metrics["recency_score"] > 0.5                 
            },
            "operational_vintage": {
                "positive": "The company's operational history signifies market experience and stability.",
                "negative": "The company's relatively recent entry into the market may come with navigational challenges.",
                "condition": lambda metrics: metrics["operational_vintage"] >= 24
            }
        }

        # Function to generate insights based on current metrics
        def generate_insights(metrics):
            positive_insights = []
            negative_insights = []

            for metric, details in insights.items():
                current_value = metrics.get(metric)
                print(f"Debug: {metric} value: ", metrics.get(metric))
                if metric == "invoice_frequency" and isinstance(current_value, str):
                    try:
                        current_value = int(current_value)
                    except ValueError:
                        print("Error: Cannot convert Invoice Frequency to an integer.")
                        current_value = 0  # or some other appropriate fallback

                metrics[metric] = current_value

                if details["condition"](metrics):
                    positive_insights.append(details["positive"])
                else:
                    negative_insights.append(details["negative"])
            if not negative_insights:
                default_observation = "Comprehensive analysis reveals a stable and promising financial engagement, with no areas of concern identified."
                negative_insights.append(default_observation)

            return positive_insights, negative_insights
        
        positive_insights, negative_insights = generate_insights(static_metrics)

        print(f"Credit Score: {final_score:.2f}\n")
        print("Highlights:")
        for insight in positive_insights:
            print(f"- {insight}")

        print("\nObservations:")
        for insight in negative_insights:
            print(f"- {insight}")
            
        base_verdict = ""
        sentiment = ""
        
        if final_score >= 50:
            base_verdict = "This transaction appears strongly favorable."
        elif final_score >= 40:
            base_verdict = "This transaction seems generally favorable."
        elif final_score >= 30:
            base_verdict = "This transaction presents a neutral standpoint."
        else:
            base_verdict = "Exercising caution is recommended."

        if len(positive_insights) > len(negative_insights):
            sentiment = "Overall, the indicators suggest a good potential for financing."
        elif len(positive_insights) < len(negative_insights):
            sentiment = "However, there are several points of concern that warrant further due diligence."
        
        verdict = f"{base_verdict} {sentiment}"
        
        print(f"\nFinal Verdict: {verdict}")
        
        transaction_log_entry = {
            "request_id": transaction_uuid,
            "request_dttm": timestamp_str,
            "expiry_dttm": expiry_dttm_str,
            "input": {
                "borrower_gst": invoice_data['borrower_gst'],
                "trader_gst": invoice_data['trader_gst'],
                "current_invoice_amount": invoice_data['current_invoice_amount']
            },
            "output": {
                "credit_score": final_score,
                "request_id": transaction_uuid,
                "final_verdict": verdict,
                "highlights": positive_insights,
                "observations": negative_insights
            },
            "invoice_to_cashflow": recent_ema,
            "recency_invoice_data": recency_invoice_data,
            "static_metrics": static_metrics,
            "metric_contributions":  formatted_metric_contributions,
        }

        def convert_all_timestamps(obj):
            if isinstance(obj, pd.Timestamp):
                return obj.isoformat()
            elif isinstance(obj, dict):
                return {k: convert_all_timestamps(v) for k, v in obj.items()}
            elif isinstance(obj, list):
                return [convert_all_timestamps(elem) for elem in obj]
            return obj

        transaction_log_entry = convert_all_timestamps(transaction_log_entry)
        
        def convert_datetime_to_string(obj):
            if isinstance(obj, dict):
                for key, value in obj.items():
                    obj[key] = convert_datetime_to_string(value)
            elif isinstance(obj, list):
                obj = [convert_datetime_to_string(item) for item in obj]
            elif isinstance(obj, datetime):
                return obj.isoformat()
            return obj

        transaction_log_entry = convert_datetime_to_string(transaction_log_entry)

        file_name = f"{transaction_uuid}.json"
        with open(file_name, 'w') as log_file:
            json.dump(transaction_log_entry, log_file)
        current_date = datetime.now()
        year = current_date.strftime("%Y")
        month = current_date.strftime("%m")
        day = current_date.strftime("%d")

        # GCS bucket name
        bucket_name = ''  # Replace with your GCS bucket name

        # Create the GCS file path
        gcs_file_path = f"credit_recommendation_results/year={year}/month={month}/day={day}/{file_name}"

        try:
            # Get bucket
            bucket = storage_client.bucket(bucket_name)
            
            # Create blob
            blob = bucket.blob(gcs_file_path)
            
            # Upload file
            blob.upload_from_filename(file_name)
            
            print(f"File '{file_name}' uploaded as '{gcs_file_path}' in the bucket '{bucket_name}'.")
        except Exception as e:
            print(f"File upload failed: {str(e)}")
        
        response = OrderedDict([
            ("base_score", final_base_score),
            ("credit_score", final_score),
            ("request_id", transaction_uuid),
            ("request_dttm", timestamp_str),
            ("expiry_dttm", expiry_dttm_str),
            ("highlights", positive_insights),
            ("observations", negative_insights),
            ("final_verdict", verdict)
        ])

        if data.get('debug', False):
            response["Metric Contributions"] = major_contributors

        response_json = json.dumps(response)
        
        return response_json

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8115)