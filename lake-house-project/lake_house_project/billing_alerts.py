from typing import Dict

from aws_cdk import (
    Stack,
    aws_budgets as budgets,
)


#Cost Explorer service names for everything the lakehouse uses
#(DataBrew is billed under AWS Glue; EBS and NAT/data transfer under EC2 - Other)
LAKEHOUSE_SERVICES = [
    "Amazon Managed Streaming for Apache Kafka",
    "Amazon Virtual Private Cloud",
    "Amazon Relational Database Service",
    "Amazon Elastic Compute Cloud - Compute",
    "EC2 - Other",
    "AWS Glue",
    "Amazon Redshift",
    "Amazon Simple Storage Service",
    "AWS Key Management Service",
    "AWS Secrets Manager",
    "AWS Lambda",
    "AWS Step Functions",
    "Amazon Athena",
    "AWS DataSync",
    "AmazonCloudWatch",
]

#(threshold %, ACTUAL or FORECASTED)
ALERTS = [
    (50, "ACTUAL"),
    (80, "ACTUAL"),
    (100, "ACTUAL"),
    (100, "FORECASTED"),
]


class LakehouseBillingAlerts:
    """Monthly AWS Budget on the lakehouse services, emailing at 50/80/100% actual and 100% forecast.

    Budgets can't filter on the Project tag here: cost allocation tags can only be
    activated from the organization's management account. The budget filters on the
    services the lakehouse uses instead, which leaves out account-wide security services.

    Resources are created directly on the stack (not a nested Construct)
    so their CloudFormation logical IDs stay unchanged.
    """

    def __init__(
        self,
        scope: Stack,
        alert_email: str,
        monthly_limit_usd: float,
        tags: Dict[str, str],
    ) -> None:

        #emails go straight from Budgets to the address; no SNS topic or confirmation needed
        notifications = [
            budgets.CfnBudget.NotificationWithSubscribersProperty(
                notification=budgets.CfnBudget.NotificationProperty(
                    notification_type=notification_type,
                    comparison_operator="GREATER_THAN",
                    threshold=threshold,
                    threshold_type="PERCENTAGE",
                ),
                subscribers=[
                    budgets.CfnBudget.SubscriberProperty(subscription_type="EMAIL", address=alert_email)
                ],
            )
            for threshold, notification_type in ALERTS
        ]

        self.budget = budgets.CfnBudget(
            scope,
            "LakehouseMonthlyBudget",
            budget=budgets.CfnBudget.BudgetDataProperty(
                budget_name="lakehouse-monthly-budget-nn",
                budget_type="COST",
                time_unit="MONTHLY",
                budget_limit=budgets.CfnBudget.SpendProperty(amount=monthly_limit_usd, unit="USD"),
                cost_filters={"Service": LAKEHOUSE_SERVICES},
                #measure real usage: credits and refunds would hide spend
                cost_types=budgets.CfnBudget.CostTypesProperty(
                    include_credit=False,
                    include_refund=False,
                ),
            ),
            notifications_with_subscribers=notifications,
            #budgets use their own tag property, so the app-wide tags don't reach them
            resource_tags=[
                budgets.CfnBudget.ResourceTagProperty(key=key, value=value) for key, value in tags.items()
            ],
        )
