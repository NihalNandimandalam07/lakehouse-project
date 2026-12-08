from pathlib import Path

from aws_cdk import (
    Stack,
    CfnOutput,
    Duration,
    BundlingOptions,
    DockerImage,
    aws_ec2 as ec2,
    aws_glue as glue,
    aws_iam as iam,
    aws_kms as kms,
    aws_lambda as lambda_,
    aws_rds as rds,
    aws_s3 as s3,
    aws_datasync as datasync,
    aws_scheduler as scheduler,
    aws_stepfunctions as sfn,
    aws_stepfunctions_tasks as tasks,
)

from lake_house_project.msk import PipLocalBundling


LAMBDA_DIR = Path(__file__).resolve().parent.parent / "lambda_functions"

#COVID-19 Data Hub subscription (Data Exchange, us-west-2)
COVID_DATA_SET_ID = "0315a448d5531be81c272c129c187e8d"
COVID_DATA_SET_REGION = "us-west-2"

#S3 prefix list for the S3 gateway endpoint in us-east-2
S3_PREFIX_LIST = "pl-7ba54012"


class LakehouseRealtimeRun:
    """Scheduled end-to-end runs: push new data to every source, ingest it, then run the ETL workflow.

    Schedule (twice a day) -> lakehouse-realtime-run-nn state machine:
      1. data generator Lambda: new MySQL rows, a new customers CSV, Kafka messages
      2. in parallel: MSK producer + Glue streaming job, rds-to-s3 Glue job,
         DataSync flat files, Data Exchange COVID export
      3. the existing lakehouse-etl-workflow-nn (landing -> ... -> Redshift)

    Resources are created directly on the stack (not a nested Construct)
    so their CloudFormation logical IDs stay unchanged.
    """

    def __init__(
        self,
        scope: Stack,
        vpc: ec2.IVpc,
        rds_sg: ec2.ISecurityGroup,
        endpoint_sg: ec2.ISecurityGroup,
        mysql_db: rds.DatabaseInstance,
        source_bucket: s3.IBucket,
        landing_bucket: s3.IBucket,
        kms_key: kms.IKey,
        msk_producer: lambda_.IFunction,
        streaming_job: glue.CfnJob,
        rds_to_s3_job: glue.CfnJob,
        datasync_task: datasync.CfnTask,
        etl_state_machine: sfn.IStateMachine,
        schedule_expression: str,
        schedule_end: str,
        streaming_minutes: int = 8,
    ) -> None:

        ##
        ## Data generator Lambda (in the VPC, to reach MySQL)
        ##
        generator_sg = ec2.SecurityGroup(
            scope,
            "LakehouseDataGeneratorSG",
            vpc=vpc,
            security_group_name="lakehouse-data-generator-sg-nn",
            allow_all_outbound=False,
        )

        generator_sg.add_egress_rule(
            peer=rds_sg,
            connection=ec2.Port.tcp(3306),
            description="Data generator to MySQL",
        )
        rds_sg.add_ingress_rule(
            peer=generator_sg,
            connection=ec2.Port.tcp(3306),
            description="Data generator to MySQL",
        )

        #Secrets Manager through the interface endpoint
        generator_sg.add_egress_rule(
            peer=endpoint_sg,
            connection=ec2.Port.tcp(443),
            description="Data generator to VPC endpoints",
        )
        endpoint_sg.add_ingress_rule(
            peer=generator_sg,
            connection=ec2.Port.tcp(443),
            description="Allow HTTPS from the data generator",
        )

        #source bucket through the S3 gateway endpoint
        generator_sg.add_egress_rule(
            peer=ec2.Peer.prefix_list(S3_PREFIX_LIST),
            connection=ec2.Port.tcp(443),
            description="Data generator to S3 Gateway Endpoint",
        )

        self.generator_role = iam.Role(
            scope,
            "LakehouseDataGeneratorRole",
            role_name="lakehouse-data-generator-role-nn",
            assumed_by=iam.ServicePrincipal("lambda.amazonaws.com"),
            managed_policies=[
                iam.ManagedPolicy.from_aws_managed_policy_name(
                    "service-role/AWSLambdaVPCAccessExecutionRole"
                )
            ],
        )
        mysql_db.secret.grant_read(self.generator_role)
        source_bucket.grant_read_write(self.generator_role, "flatfiles/*")
        kms_key.grant_encrypt_decrypt(self.generator_role)

        generator_dir = LAMBDA_DIR / "data_generator"
        self.generator = lambda_.Function(
            scope,
            "LakehouseDataGenerator",
            function_name="lakehouse-data-generator-nn",
            runtime=lambda_.Runtime.PYTHON_3_12,
            handler="handler.handler",
            code=lambda_.Code.from_asset(
                str(generator_dir),
                bundling=BundlingOptions(
                    image=DockerImage.from_registry("unused-local-bundling"),
                    local=PipLocalBundling(generator_dir),
                ),
            ),
            role=self.generator_role,
            timeout=Duration.seconds(60),
            memory_size=256,
            vpc=vpc,
            vpc_subnets=ec2.SubnetSelection(subnet_type=ec2.SubnetType.PRIVATE_ISOLATED),
            security_groups=[generator_sg],
            environment={
                "SOURCE_BUCKET": source_bucket.bucket_name,
                "DB_HOST": mysql_db.db_instance_endpoint_address,
                "DB_NAME": "lakehousedb",
                "DB_SECRET_ARN": mysql_db.secret.secret_arn,
            },
        )

        ##
        ## COVID export Lambda (outside the VPC: the data set is in us-west-2)
        ##
        self.covid_export_role = iam.Role(
            scope,
            "LakehouseCovidExportRole",
            role_name="lakehouse-covid-export-role-nn",
            assumed_by=iam.ServicePrincipal("lambda.amazonaws.com"),
            managed_policies=[
                iam.ManagedPolicy.from_aws_managed_policy_name(
                    "service-role/AWSLambdaBasicExecutionRole"
                )
            ],
        )
        #export jobs are created at run time, so their ARNs aren't known in advance
        self.covid_export_role.add_to_policy(
            iam.PolicyStatement(
                actions=[
                    "dataexchange:ListDataSetRevisions",
                    "dataexchange:ListRevisionAssets",
                    "dataexchange:GetAsset",
                    "dataexchange:CreateJob",
                    "dataexchange:StartJob",
                    "dataexchange:GetJob",
                ],
                resources=["*"],
            )
        )
        #the export reads from Data Exchange's own buckets with the caller's permissions
        #(same statement as the AWSDataExchangeSubscriberFullAccess managed policy)
        self.covid_export_role.add_to_policy(
            iam.PolicyStatement(
                actions=["s3:GetObject"],
                resources=["arn:aws:s3:::*aws-data-exchange*"],
                conditions={"ForAnyValue:StringEquals": {"aws:CalledVia": ["dataexchange.amazonaws.com"]}},
            )
        )
        #and writes the files to landing the same way
        landing_bucket.grant_put(self.covid_export_role, "third-party-covid19/*")
        kms_key.grant_encrypt_decrypt(self.covid_export_role)

        self.covid_export = lambda_.Function(
            scope,
            "LakehouseCovidExport",
            function_name="lakehouse-covid-export-nn",
            runtime=lambda_.Runtime.PYTHON_3_12,
            handler="handler.handler",
            code=lambda_.Code.from_asset(str(LAMBDA_DIR / "covid_export")),
            role=self.covid_export_role,
            timeout=Duration.minutes(10),
            memory_size=128,
            environment={
                "DATA_SET_ID": COVID_DATA_SET_ID,
                "DATA_SET_REGION": COVID_DATA_SET_REGION,
                "LANDING_BUCKET": landing_bucket.bucket_name,
                "KMS_KEY_ARN": kms_key.key_arn,
            },
        )

        ##
        ## State machine
        ##
        generate = tasks.LambdaInvoke(
            scope,
            "GenerateSourceData",
            lambda_function=self.generator,
            payload_response_only=True,
            result_path="$.generated",
        )

        #each ingestion branch ends with {"ok": true} or, if any step in it fails, {"ok": false, "error": ...}
        #so one failing source never cancels the Kafka branch before it stops the streaming job
        def branch_result(name: str, steps: list) -> sfn.Pass:
            failed = sfn.Pass(
                scope,
                f"{name}Failed",
                parameters={"ok": False, "error.$": "$.error"},
            )
            for step in steps:
                step.add_catch(failed, result_path="$.error")
            return sfn.Pass(scope, f"{name}Done", result=sfn.Result.from_object({"ok": True}))

        #Kafka: publish, run the streaming job long enough to land the messages, then stop it
        publish = tasks.LambdaInvoke(
            scope,
            "PublishToMSK",
            lambda_function=msk_producer,
            payload=sfn.TaskInput.from_object({
                "messages": sfn.JsonPath.list_at("$.generated.messages"),
            }),
            payload_response_only=True,
            result_path=sfn.JsonPath.DISCARD,
        )

        streaming_job_arn = f"arn:aws:glue:{scope.region}:{scope.account}:job/{streaming_job.ref}"

        #Glue's own timeout (minutes) stops the job even if this workflow never reaches the stop step
        start_streaming = tasks.CallAwsService(
            scope,
            "StartStreamingJob",
            service="glue",
            action="startJobRun",
            parameters={"JobName": streaming_job.ref, "Timeout": 30},
            iam_resources=[streaming_job_arn],
            result_path="$.streaming",
        )

        wait_streaming = sfn.Wait(
            scope,
            "LetStreamingJobRun",
            time=sfn.WaitTime.duration(Duration.minutes(streaming_minutes)),
        )

        stop_streaming = tasks.CallAwsService(
            scope,
            "StopStreamingJob",
            service="glue",
            action="batchStopJobRun",
            parameters={
                "JobName": streaming_job.ref,
                "JobRunIds": sfn.JsonPath.array(sfn.JsonPath.string_at("$.streaming.JobRunId")),
            },
            iam_resources=[streaming_job_arn],
            result_path=sfn.JsonPath.DISCARD,
        )

        #give the job a minute to finish its last micro-batch and shut down
        wait_stopped = sfn.Wait(
            scope,
            "WaitForStreamingStop",
            time=sfn.WaitTime.duration(Duration.minutes(1)),
        )

        kafka_branch = (
            sfn.Chain.start(publish)
            .next(start_streaming)
            .next(wait_streaming)
            .next(stop_streaming)
            .next(wait_stopped)
            .next(branch_result("Kafka", [publish, start_streaming, stop_streaming]))
        )

        #MySQL
        rds_to_s3 = tasks.GlueStartJobRun(
            scope,
            "IngestMySQL",
            glue_job_name=rds_to_s3_job.ref,
            integration_pattern=sfn.IntegrationPattern.RUN_JOB,
            result_path=sfn.JsonPath.DISCARD,
        )
        mysql_branch = sfn.Chain.start(rds_to_s3).next(branch_result("MySQL", [rds_to_s3]))

        #flat files: start DataSync and poll until it finishes
        task_arn = datasync_task.attr_task_arn
        start_datasync = tasks.CallAwsService(
            scope,
            "StartDataSync",
            service="datasync",
            action="startTaskExecution",
            parameters={"TaskArn": task_arn},
            iam_resources=[task_arn],
            result_path="$.datasync",
        )

        wait_datasync = sfn.Wait(
            scope,
            "WaitForDataSync",
            time=sfn.WaitTime.duration(Duration.seconds(30)),
        )

        describe_datasync = tasks.CallAwsService(
            scope,
            "CheckDataSync",
            service="datasync",
            action="describeTaskExecution",
            parameters={"TaskExecutionArn": sfn.JsonPath.string_at("$.datasync.TaskExecutionArn")},
            iam_resources=[f"{task_arn}/execution/*"],
            result_selector={"Status.$": "$.Status"},
            result_path="$.datasync_status",
        )

        datasync_done = branch_result("DataSync", [start_datasync, describe_datasync])
        datasync_error = sfn.Pass(
            scope,
            "DataSyncError",
            parameters={"ok": False, "error": "DataSync task execution ended in ERROR"},
        )

        datasync_branch = (
            sfn.Chain.start(start_datasync)
            .next(wait_datasync)
            .next(describe_datasync)
            .next(
                sfn.Choice(scope, "DataSyncFinished?")
                .when(sfn.Condition.string_equals("$.datasync_status.Status", "SUCCESS"), datasync_done)
                .when(sfn.Condition.string_equals("$.datasync_status.Status", "ERROR"), datasync_error)
                .otherwise(wait_datasync)
            )
        )

        #COVID
        covid = tasks.LambdaInvoke(
            scope,
            "ExportCovidData",
            lambda_function=self.covid_export,
            payload_response_only=True,
            result_path=sfn.JsonPath.DISCARD,
        )
        covid_branch = sfn.Chain.start(covid).next(branch_result("Covid", [covid]))

        ingest = sfn.Parallel(
            scope,
            "IngestSources",
            result_path="$.ingest",
        )
        ingest.branch(kafka_branch)
        ingest.branch(mysql_branch)
        ingest.branch(datasync_branch)
        ingest.branch(covid_branch)

        #the existing workflow, waiting for it to finish
        run_etl = tasks.StepFunctionsStartExecution(
            scope,
            "RunETLWorkflow",
            state_machine=etl_state_machine,
            integration_pattern=sfn.IntegrationPattern.RUN_JOB,
            result_path=sfn.JsonPath.DISCARD,
        )

        failure = sfn.Fail(
            scope,
            "RealtimeRunFailed",
            cause="Data push, ingestion or the ETL workflow failed",
        )
        for step in [generate, ingest, run_etl]:
            step.add_catch(failure, result_path="$.error")

        #only run the ETL when every source was ingested
        all_ingested = (
            sfn.Choice(scope, "AllSourcesIngested?")
            .when(
                sfn.Condition.or_(*[
                    sfn.Condition.boolean_equals(f"$.ingest[{i}].ok", False) for i in range(4)
                ]),
                failure,
            )
            .otherwise(run_etl.next(sfn.Succeed(scope, "RealtimeRunSucceeded")))
        )

        definition = sfn.Chain.start(generate).next(ingest).next(all_ingested)

        self.state_machine = sfn.StateMachine(
            scope,
            "LakehouseRealtimeStateMachine",
            state_machine_name="lakehouse-realtime-run-nn",
            definition_body=sfn.DefinitionBody.from_chainable(definition),
            timeout=Duration.hours(4),
        )

        ##
        ## Schedule
        ##
        scheduler_role = iam.Role(
            scope,
            "LakehouseRealtimeSchedulerRole",
            role_name="lakehouse-realtime-scheduler-role-nn",
            assumed_by=iam.ServicePrincipal("scheduler.amazonaws.com"),
        )
        self.state_machine.grant_start_execution(scheduler_role)

        #schedules can't be tagged, but their group can (and gets the app's Project tag)
        schedule_group = scheduler.CfnScheduleGroup(
            scope,
            "LakehouseScheduleGroup",
            name="lakehouse-schedules-nn",
        )

        self.schedule = scheduler.CfnSchedule(
            scope,
            "LakehouseRealtimeSchedule",
            name="lakehouse-realtime-schedule-nn",
            group_name=schedule_group.ref,
            description="Runs the lakehouse end to end with new source data",
            schedule_expression=schedule_expression,
            schedule_expression_timezone="America/New_York",
            #no more runs after this time
            end_date=schedule_end,
            flexible_time_window=scheduler.CfnSchedule.FlexibleTimeWindowProperty(mode="OFF"),
            target=scheduler.CfnSchedule.TargetProperty(
                arn=self.state_machine.state_machine_arn,
                role_arn=scheduler_role.role_arn,
                input="{}",
            ),
            state="ENABLED",
        )

        #outputs
        CfnOutput(
            scope,
            "LakehouseRealtimeStateMachineArn",
            value=self.state_machine.state_machine_arn
        )
