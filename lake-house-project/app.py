#!/usr/bin/env python3
import os

import aws_cdk as cdk

from lake_house_project.lake_house_project_stack import LakeHouseProjectStack


#tags on every resource: project name, plus the two that keep the cleanup automation away
PROJECT_TAGS = {
    "Project": "VR-lakehouse",
    "KeepAlive": "true",
    "NukeExempt": "true",
}

app = cdk.App()
LakeHouseProjectStack(
    app, 
    "LakeHouseProjectStack",
    env=cdk.Environment(
        account=os.getenv('CDK_DEFAULT_ACCOUNT'),
        region=os.getenv("us-east-2")
    ),
    #stack-level tags: CloudFormation copies them onto every resource that supports tags
    tags=PROJECT_TAGS,
    # If you don't specify 'env', this stack will be environment-agnostic.
    # Account/Region-dependent features and context lookups will not work,
    # but a single synthesized template can be deployed anywhere.

    # Uncomment the next line to specialize this stack for the AWS Account
    # and Region that are implied by the current CLI configuration.

    #env=cdk.Environment(account=os.getenv('CDK_DEFAULT_ACCOUNT'), region=os.getenv('CDK_DEFAULT_REGION')),

    # Uncomment the next line if you know exactly what Account and Region you
    # want to deploy the stack to. */

    #env=cdk.Environment(account='123456789012', region='us-east-1'),

    # For more information, see https://docs.aws.amazon.com/cdk/latest/guide/environments.html
    )

#tag every taggable resource in the app (and the stack itself)
for key, value in PROJECT_TAGS.items():
    cdk.Tags.of(app).add(key, value)

app.synth()
