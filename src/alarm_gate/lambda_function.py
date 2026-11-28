"""AlarmGate: enable or disable a CloudWatch alarm's actions on a schedule.

Used to confine the market-stream "no trades flushed" alarm to market hours
(6:30 AM-1:00 PM PT weekdays) without a composite alarm. EventBridge Scheduler
invokes this with {"alarm_name": "...", "action": "enable"|"disable"}.

Disabling actions does NOT disable evaluation: the alarm keeps computing its
state, it just won't notify SNS while disabled. That's deliberate — re-enabling
at market open always starts from a clean "not notifying yet" state rather
than an alarm that silently latched into ALARM overnight and fires the instant
actions come back on.
"""
import logging
import boto3

log = logging.getLogger()
log.setLevel(logging.INFO)

cloudwatch = boto3.client("cloudwatch")


def lambda_handler(event, context):
    alarm_name = event["alarm_name"]
    action = event["action"]

    if action == "enable":
        cloudwatch.enable_alarm_actions(AlarmNames=[alarm_name])
    elif action == "disable":
        cloudwatch.disable_alarm_actions(AlarmNames=[alarm_name])
    else:
        raise ValueError(f"action must be 'enable' or 'disable', got {action!r}")

    log.info("%s actions for alarm %s", action, alarm_name)
    return {"statusCode": 200, "alarm_name": alarm_name, "action": action}
