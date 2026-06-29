"""
===============================================================================
Traffic Shaping Agent
Author: SS

PURPOSE
-------
This agent intelligently determines which advertising campaign should receive
an incoming impression opportunity.

The goal is NOT simply choosing the highest bid.

Instead it balances:

1. Budget pacing
2. Campaign priority
3. Predicted quality
4. Daily spend
5. Campaign health

AWS SERVICES USED
-----------------
Amazon SQS
    Incoming impression requests

Amazon DynamoDB
    Campaign configuration
    Campaign budgets
    Campaign delivery metrics

Amazon Kinesis
    Delivery event stream

Amazon CloudWatch
    Logging

Amazon Lambda
    Execution environment

ASSUMPTIONS
-----------
1. Campaigns already exist inside DynamoDB.

2. Budgets refresh once per day.

3. Spend values are updated continuously.

4. Incoming requests already passed fraud detection.

5. User segmentation has already occurred upstream.

6. Campaign targeting has already filtered candidates.

7. Only eligible campaigns are evaluated.

8. This agent executes in under 100ms.

9. Multiple Lambda executions may happen simultaneously.

10. DynamoDB uses optimistic locking.

===============================================================================
"""

import json
import math
import time
import logging

import boto3

logger = logging.getLogger()
logger.setLevel(logging.INFO)

dynamodb = boto3.resource("dynamodb")
kinesis = boto3.client("kinesis")
sqs = boto3.client("sqs")

campaign_table = dynamodb.Table("Campaigns")
metrics_table = dynamodb.Table("CampaignMetrics")

STREAM_NAME = "TrafficEvents"


###########################################################################
# Campaign Scoring
###########################################################################

def score_campaign(campaign):
    """
    PURPOSE
    -------
    Produces an overall traffic priority score.

    ASSUMPTIONS
    -----------
    Higher score = more likely to receive traffic.

    Components

    Remaining Budget
        Campaigns with money remaining receive higher score.

    CTR
        Better historical CTR increases score.

    Priority
        Business priority multiplier.

    Pacing
        Campaigns behind schedule receive bonus.
    """

    remaining_budget = max(
        campaign["daily_budget"] - campaign["spent_today"],
        0
    )

    budget_ratio = remaining_budget / campaign["daily_budget"]

    ctr_score = campaign["historical_ctr"]

    pacing = campaign["expected_delivery"] - campaign["actual_delivery"]

    pacing_bonus = max(pacing, 0)

    score = (
        budget_ratio * 0.40 +
        ctr_score * 0.30 +
        campaign["priority"] * 0.20 +
        pacing_bonus * 0.10
    )

    return score


###########################################################################
# Budget Check
###########################################################################

def budget_available(campaign):
    """
    PURPOSE
    -------
    Prevent overspend.

    ASSUMPTION
    ----------
    Campaign is immediately ineligible once
    daily budget has been exhausted.
    """

    return campaign["spent_today"] < campaign["daily_budget"]


###########################################################################
# Select Winner
###########################################################################

def select_campaign(campaigns):
    """
    PURPOSE
    -------
    Evaluate every campaign.

    Remove campaigns without budget.

    Score remaining campaigns.

    Return highest score.
    """

    candidates = []

    for campaign in campaigns:

        if not budget_available(campaign):
            continue

        score = score_campaign(campaign)

        candidates.append(
            (score, campaign)
        )

    if not candidates:
        return None

    candidates.sort(
        key=lambda x: x[0],
        reverse=True
    )

    return candidates[0][1]


###########################################################################
# Store Metrics
###########################################################################

def update_metrics(campaign_id):

    """
    PURPOSE
    -------
    Increment delivery count.

    ASSUMPTION
    ----------
    This metric powers dashboards,
    pacing,
    future optimization.
    """

    metrics_table.update_item(
        Key={"campaign_id": campaign_id},
        UpdateExpression="""
            ADD impressions :i
        """,
        ExpressionAttributeValues={
            ":i": 1
        }
    )


###########################################################################
# Publish Event
###########################################################################

def publish_event(campaign, request):

    """
    PURPOSE
    -------
    Send impression event downstream.

    CONSUMERS
    ---------
    Analytics

    Billing

    ML Training

    Attribution

    Real-time dashboards
    """

    event = {

        "timestamp": int(time.time()),

        "campaign_id": campaign["campaign_id"],

        "request_id": request["request_id"],

        "bid": campaign["bid"],

        "publisher": request["publisher"],

        "device": request["device"]
    }

    kinesis.put_record(
        StreamName=STREAM_NAME,
        Data=json.dumps(event),
        PartitionKey=campaign["campaign_id"]
    )


###########################################################################
# Load Campaigns
###########################################################################

def load_campaigns():

    """
    PURPOSE
    -------
    Retrieve active campaigns.

    ASSUMPTION
    ----------
    Table scan shown for simplicity.

    Production would instead:

    Query by segment

    Query by targeting

    Cache results

    Redis

    Elasticache
    """

    response = campaign_table.scan()

    return response["Items"]


###########################################################################
# Main Lambda Handler
###########################################################################

def lambda_handler(event, context):

    """
    MAIN EXECUTION FLOW

    1 Receive impression request

    2 Load campaigns

    3 Select winner

    4 Publish event

    5 Update metrics

    6 Return campaign

    EXPECTED LATENCY

    30-80ms

    Designed for horizontal scaling.

    Lambda automatically scales
    with impression volume.
    """

    request = json.loads(event["Records"][0]["body"])

    campaigns = load_campaigns()

    winner = select_campaign(campaigns)

    if winner is None:

        logger.warning("No eligible campaign found.")

        return {
            "statusCode": 204
        }

    publish_event(
        winner,
        request
    )

    update_metrics(
        winner["campaign_id"]
    )

    logger.info(
        f"Campaign Selected {winner['campaign_id']}"
    )

    return {

        "statusCode": 200,

        "campaign_id": winner["campaign_id"],

        "creative_id": winner["creative_id"],

        "bid": winner["bid"]
    }