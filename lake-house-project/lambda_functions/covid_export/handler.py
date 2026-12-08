"""Exports the latest revision of the COVID-19 Data Exchange data set to the landing bucket.

The data set lives in another region, so this Lambda runs outside the VPC.
It overwrites the same keys each time, so the landing zone holds one copy.
"""

import os
import time

import boto3

DATA_SET_ID = os.environ["DATA_SET_ID"]
DATA_SET_REGION = os.environ["DATA_SET_REGION"]
LANDING_BUCKET = os.environ["LANDING_BUCKET"]
KMS_KEY_ARN = os.environ["KMS_KEY_ARN"]
PREFIX = "third-party-covid19"

dataexchange = boto3.client("dataexchange", region_name=DATA_SET_REGION)


def handler(event, context):
    revisions = dataexchange.list_data_set_revisions(DataSetId=DATA_SET_ID)["Revisions"]
    revision = max(revisions, key=lambda r: r["CreatedAt"])

    assets = dataexchange.list_revision_assets(DataSetId=DATA_SET_ID, RevisionId=revision["Id"])["Assets"]
    csv_assets = [asset for asset in assets if asset["Name"].endswith(".csv")]

    job = dataexchange.create_job(
        Type="EXPORT_ASSETS_TO_S3",
        Details={
            "ExportAssetsToS3": {
                "DataSetId": DATA_SET_ID,
                "RevisionId": revision["Id"],
                "AssetDestinations": [
                    {"AssetId": asset["Id"], "Bucket": LANDING_BUCKET, "Key": f"{PREFIX}/{asset['Name']}"}
                    for asset in csv_assets
                ],
                "Encryption": {"Type": "aws:kms", "KmsKeyArn": KMS_KEY_ARN},
            }
        },
    )
    dataexchange.start_job(JobId=job["Id"])

    #wait for the export so the next step reads the new file
    while True:
        state = dataexchange.get_job(JobId=job["Id"])
        if state["State"] in ("COMPLETED", "ERROR", "CANCELLED", "TIMED_OUT"):
            break
        time.sleep(10)

    if state["State"] != "COMPLETED":
        raise RuntimeError(f"Data Exchange export {job['Id']} ended {state['State']}: {state.get('Errors')}")

    print(f"Exported {len(csv_assets)} asset(s) from revision {revision['Id']} (job {job['Id']})")
    return {"job_id": job["Id"], "revision_id": revision["Id"], "assets": [a["Name"] for a in csv_assets]}
