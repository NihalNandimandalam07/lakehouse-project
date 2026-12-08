from aws_cdk import Stack
from constructs import Construct

from lake_house_project.storage import LakehouseStorage
from lake_house_project.networking import LakehouseNetworking
from lake_house_project.security_groups import LakehouseSecurityGroups
from lake_house_project.rds import LakehouseRDS
from lake_house_project.ec2_rds import LakehouseEC2
from lake_house_project.glue_rds_to_s3 import LakehouseRdsToS3
from lake_house_project.msk import LakehouseMSK
from lake_house_project.glue_kafka_to_s3 import LakehouseKafkaToS3
from lake_house_project.datasync import LakehouseDataSync
from lake_house_project.glue_landing_to_raw import LakehouseLandingToRaw
from lake_house_project.glue_raw_to_transformed import LakehouseRawToTransformed
from lake_house_project.databrew import LakehouseDataBrew
from lake_house_project.glue_transformed_to_curated import LakehouseTransformedToCurated
from lake_house_project.glue_transformed_crawler import LakehouseTransformedCrawler
from lake_house_project.redshift import LakehouseRedshift
from lake_house_project.glue_curated_to_redshift import LakehouseCuratedToRedshift
from lake_house_project.athena import LakehouseAthena
from lake_house_project.step_functions import LakehouseStepFunctions
from lake_house_project.realtime_run import LakehouseRealtimeRun
from lake_house_project.billing_alerts import LakehouseBillingAlerts

#scheduled end-to-end runs: 8 AM and 8 PM US Eastern, last run Thu 10 Dec 2026 8 PM
REALTIME_SCHEDULE = "cron(0 8,20 * * ? *)"
#EventBridge Scheduler needs the milliseconds in the end date
REALTIME_SCHEDULE_END = "2026-12-11T02:00:00.000Z"

#monthly budget for the lakehouse services (estimate is ~$191/month)
MONTHLY_BUDGET_USD = 250


class LakeHouseProjectStack(Stack):

    def __init__(self, scope: Construct, construct_id: str, **kwargs) -> None:
        super().__init__(scope, construct_id, **kwargs)

        self.storage = LakehouseStorage(self)

        self.networking = LakehouseNetworking(self)

        self.security_groups = LakehouseSecurityGroups(self, vpc=self.networking.vpc)

        self.rds = LakehouseRDS(
            self,
            vpc=self.networking.vpc,
            rds_sg=self.security_groups.rds_sg,
            kms_key=self.storage.kms_key,
        )

        self.ec2 = LakehouseEC2(
            self,
            vpc=self.networking.vpc,
            rds_sg=self.security_groups.rds_sg,
        )

        self.rds_to_s3 = LakehouseRdsToS3(
            self,
            vpc=self.networking.vpc,
            glue_sg=self.security_groups.glue_sg,
            rds_sg=self.security_groups.rds_sg,
            landing_bucket=self.storage.landing_bucket,
            script_bucket=self.storage.glue_assets_bucket,
            db_endpoint=self.rds.mysql_db.db_instance_endpoint_address,
            secret_arn=self.rds.mysql_db.secret.secret_arn,
            kms_key=self.storage.kms_key,
        )

        #MSK in the lakehouse VPC's isolated subnets, behind the stream SG
        self.msk = LakehouseMSK(
            self,
            vpc=self.networking.vpc,
            stream_sg=self.security_groups.stream_sg,
            kms_key=self.storage.kms_key,
        )

        #same subnet as the Secrets Manager and Logs endpoints
        self.kafka_to_s3 = LakehouseKafkaToS3(
            self,
            "GlueKafkaStreaming",
            subnet=self.networking.vpc.isolated_subnets[0],
            glue_security_group=self.security_groups.glue_sg,
            landing_bucket=self.storage.landing_bucket,
            script_bucket=self.storage.glue_assets_bucket,
            kms_key=self.storage.kms_key,
            script_deployment=self.rds_to_s3.deployment,
            msk_cluster=self.msk,
        )

        self.datasync = LakehouseDataSync(
            self,
            source_bucket=self.storage.source_bucket,
            landing_bucket=self.storage.landing_bucket,
            kms_key=self.storage.kms_key,
        )

        self.landing_to_raw = LakehouseLandingToRaw(
            self,
            landing_bucket=self.storage.landing_bucket,
            raw_bucket=self.storage.raw_bucket,
            script_bucket=self.storage.glue_assets_bucket,
            kms_key=self.storage.kms_key,
            script_deployment=self.rds_to_s3.deployment,
        )

        self.raw_to_transformed = LakehouseRawToTransformed(
            self,
            raw_bucket=self.storage.raw_bucket,
            transformed_bucket=self.storage.transformed_bucket,
            script_bucket=self.storage.glue_assets_bucket,
            kms_key=self.storage.kms_key,
            script_deployment=self.rds_to_s3.deployment,
        )

        self.databrew = LakehouseDataBrew(
            self,
            raw_bucket=self.storage.raw_bucket,
            transformed_bucket=self.storage.transformed_bucket,
            results_bucket=self.storage.glue_assets_bucket,
            kms_key=self.storage.kms_key,
            #first deploy into empty buckets: cdk deploy -c databrew=false
            create_jobs=self.node.try_get_context("databrew") != "false",
        )

        self.transformed_to_curated = LakehouseTransformedToCurated(
            self,
            transformed_bucket=self.storage.transformed_bucket,
            curated_bucket=self.storage.curated_bucket,
            script_bucket=self.storage.glue_assets_bucket,
            kms_key=self.storage.kms_key,
            script_deployment=self.rds_to_s3.deployment,
        )

        self.transformed_crawler = LakehouseTransformedCrawler(
            self,
            transformed_bucket=self.storage.transformed_bucket,
            curated_bucket=self.storage.curated_bucket,
            kms_key=self.storage.kms_key,
        )

        self.redshift = LakehouseRedshift(
            self,
            vpc=self.networking.vpc,
            glue_sg=self.security_groups.glue_sg,
            staging_bucket=self.storage.glue_assets_bucket,
            kms_key=self.storage.kms_key,
        )

        self.curated_to_redshift = LakehouseCuratedToRedshift(
            self,
            vpc=self.networking.vpc,
            glue_sg=self.security_groups.glue_sg,
            curated_bucket=self.storage.curated_bucket,
            script_bucket=self.storage.glue_assets_bucket,
            kms_key=self.storage.kms_key,
            redshift=self.redshift,
            script_deployment=self.rds_to_s3.deployment,
        )

        self.athena = LakehouseAthena(
            self,
            results_bucket=self.storage.athena_results_bucket,
            kms_key=self.storage.kms_key,
        )

        self.step_functions = LakehouseStepFunctions(
            self,
            landing_to_raw_job=self.landing_to_raw.job,
            raw_to_transformed_job=self.raw_to_transformed.job,
            data_quality_jobs=self.databrew.profile_jobs,
            customers_recipe_job=self.databrew.customers_recipe_job,
            transformed_to_curated_job=self.transformed_to_curated.job,
            curated_to_redshift_job=self.curated_to_redshift.job,
        )

        #twice-daily end-to-end runs with new source data
        self.realtime_run = LakehouseRealtimeRun(
            self,
            vpc=self.networking.vpc,
            rds_sg=self.security_groups.rds_sg,
            endpoint_sg=self.rds_to_s3.endpoint_sg,
            mysql_db=self.rds.mysql_db,
            source_bucket=self.storage.source_bucket,
            landing_bucket=self.storage.landing_bucket,
            kms_key=self.storage.kms_key,
            msk_producer=self.msk.producer,
            streaming_job=self.kafka_to_s3.glue_job,
            rds_to_s3_job=self.rds_to_s3.job,
            datasync_task=self.datasync.datasync_task,
            etl_state_machine=self.step_functions.state_machine,
            schedule_expression=REALTIME_SCHEDULE,
            schedule_end=REALTIME_SCHEDULE_END,
        )

        #Bucket policies: each bucket only accepts the project roles that use it
        #(Athena results and Athena reads go through the SSO admin role, always allowed)
        bucket_roles = {
            self.storage.source_bucket: [
                self.datasync.datasync_role,
                self.realtime_run.generator_role,
            ],
            self.storage.landing_bucket: [
                self.rds_to_s3.glue_role,
                self.kafka_to_s3.glue_role,
                self.datasync.datasync_role,
                self.landing_to_raw.glue_role,
                self.realtime_run.covid_export_role,
            ],
            self.storage.raw_bucket: [
                self.landing_to_raw.glue_role,
                self.raw_to_transformed.glue_role,
                self.databrew.databrew_role,
            ],
            self.storage.transformed_bucket: [
                self.raw_to_transformed.glue_role,
                self.databrew.databrew_role,
                self.transformed_to_curated.glue_role,
                self.transformed_crawler.crawler_role,
            ],
            self.storage.curated_bucket: [
                self.transformed_to_curated.glue_role,
                self.curated_to_redshift.glue_role,
                self.transformed_crawler.crawler_role,
            ],
            self.storage.glue_assets_bucket: [
                self.rds_to_s3.glue_role,
                self.kafka_to_s3.glue_role,
                self.landing_to_raw.glue_role,
                self.raw_to_transformed.glue_role,
                self.transformed_to_curated.glue_role,
                self.curated_to_redshift.glue_role,
                self.databrew.databrew_role,
                self.redshift.role,
                self.rds_to_s3.deployment.handler_role,
            ],
            self.storage.athena_results_bucket: [],
        }
        for bucket, roles in bucket_roles.items():
            self.storage.restrict_access(self, bucket, roles)

        #billing alerts; the email comes from the git-ignored cdk.context.json
        #so it isn't published in this public repo
        alert_email = self.node.try_get_context("alert_email")
        if not alert_email:
            raise ValueError(
                'Set the billing alert email in cdk.context.json: {"alert_email": "you@example.com"}'
            )
        self.billing_alerts = LakehouseBillingAlerts(
            self,
            alert_email=alert_email,
            monthly_limit_usd=MONTHLY_BUDGET_USD,
            tags=self.tags.tag_values(),
        )
