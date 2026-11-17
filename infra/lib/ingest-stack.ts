import * as path from 'node:path';
import * as cdk from 'aws-cdk-lib/core';
import * as iam from 'aws-cdk-lib/aws-iam';
import * as lambda from 'aws-cdk-lib/aws-lambda';
import * as logs from 'aws-cdk-lib/aws-logs';
import * as scheduler from 'aws-cdk-lib/aws-scheduler';
import * as secretsmanager from 'aws-cdk-lib/aws-secretsmanager';
import * as sqs from 'aws-cdk-lib/aws-sqs';
import * as sns from 'aws-cdk-lib/aws-sns';
import * as subscriptions from 'aws-cdk-lib/aws-sns-subscriptions';
import * as cloudwatch from 'aws-cdk-lib/aws-cloudwatch';
import * as cwActions from 'aws-cdk-lib/aws-cloudwatch-actions';
import { PythonFunction } from '@aws-cdk/aws-lambda-python-alpha';
import { Construct } from 'constructs';

export interface FidelityIngestStackProps extends cdk.StackProps {
  /** Where alarm emails go. */
  readonly alertEmail?: string;
}

/**
 * Phase 3 (3a–3d):
 *  3a  PullPortfolioRole: least-privilege role for the Lambda only
 *      (replaces the shared TradingPipelineRole, which stays for EC2 until S1).
 *  3b  Scheduler role managed here, 2 retries, SQS dead-letter queue.
 *  3c  Alarms → SNS email: Lambda errors, DLQ messages, missing runs.
 *  3d  Log retention 3 months.
 * Lambda code is unchanged (3e, the SnapTrade method fix, is a separate PR).
 */
export class FidelityIngestStack extends cdk.Stack {
  constructor(scope: Construct, id: string, props?: FidelityIngestStackProps) {
    super(scope, id, props);

    const alertEmail = props?.alertEmail ?? 'vi.octavio11@gmail.com';

    // Existing resources referenced by name (no cross-stack exports, so the
    // Data stack doesn't change).
    const snaptradeSecret = secretsmanager.Secret.fromSecretNameV2(
      this, 'SnaptradeSecret', 'fidelity-pipeline/snaptrade',
    );
    const holdingsTableArn =
      `arn:aws:dynamodb:${this.region}:${this.account}:table/FidelityHoldings`;

    // ---------------------------------------------------------------- 3d logs
    const logGroup = new logs.LogGroup(this, 'PullPortfolioLogGroup', {
      logGroupName: '/aws/lambda/PullFidelityPortfolio',
      retention: logs.RetentionDays.THREE_MONTHS,
      removalPolicy: cdk.RemovalPolicy.RETAIN,
    });

    // ---------------------------------------------------------------- 3a role
    const pullPortfolioRole = new iam.Role(this, 'PullPortfolioRole', {
      roleName: 'PullPortfolioRole',
      description: 'Least-privilege execution role for PullFidelityPortfolio',
      assumedBy: new iam.ServicePrincipal('lambda.amazonaws.com'),
    });
    pullPortfolioRole.addToPolicy(new iam.PolicyStatement({
      sid: 'WriteSnapshots',
      actions: ['dynamodb:PutItem'],
      resources: [holdingsTableArn],
    }));
    pullPortfolioRole.addToPolicy(new iam.PolicyStatement({
      sid: 'WriteOwnLogs',
      actions: ['logs:CreateLogStream', 'logs:PutLogEvents'],
      resources: [logGroup.logGroupArn, `${logGroup.logGroupArn}:*`],
    }));
    snaptradeSecret.grantRead(pullPortfolioRole);

    // ---------------------------------------------------------------- Lambda
    const pullPortfolioFn = new PythonFunction(this, 'PullFidelityPortfolio', {
      functionName: 'PullFidelityPortfolio',
      entry: path.join(__dirname, '../../src/pull_portfolio'),
      runtime: lambda.Runtime.PYTHON_3_15,
      architecture: lambda.Architecture.ARM_64,
      memorySize: 128,
      timeout: cdk.Duration.seconds(30),
      ephemeralStorageSize: cdk.Size.mebibytes(512),
      handler: 'lambda_handler',
      index: 'lambda_function.py',
      environment: {
        SNAPTRADE_SECRET_ID: 'fidelity-pipeline/snaptrade',
      },
      role: pullPortfolioRole,
      logGroup,
      // No python3.15 build image exists yet; deps are pure Python apart from
      // cryptography/cffi, which ship aarch64 wheels.
      bundling: {
        platform: 'linux/arm64',
        image: cdk.DockerImage.fromRegistry('python:3.13-slim'),
        command: [
          'bash', '-c',
          'pip install -r requirements.txt -t /asset-output && cp -au . /asset-output',
        ],
      },
    });
    pullPortfolioFn.applyRemovalPolicy(cdk.RemovalPolicy.RETAIN);

    // ---------------------------------------------------------------- 3b schedule
    const scheduleDlq = new sqs.Queue(this, 'ScheduleDlq', {
      queueName: 'fidelity-hourly-snapshot-dlq',
      retentionPeriod: cdk.Duration.days(14),
      encryption: sqs.QueueEncryption.SQS_MANAGED,
      enforceSSL: true,
    });

    const schedulerRole = new iam.Role(this, 'HourlySnapshotSchedulerRole', {
      roleName: 'HourlySnapshotSchedulerRole',
      assumedBy: new iam.ServicePrincipal('scheduler.amazonaws.com', {
        conditions: { StringEquals: { 'aws:SourceAccount': this.account } },
      }),
    });
    pullPortfolioFn.grantInvoke(schedulerRole);
    scheduleDlq.grantSendMessages(schedulerRole);

    const hourlySchedule = new scheduler.CfnSchedule(this, 'HourlyFidelitySnapshot', {
      name: 'HourlyFidelitySnapshot',
      scheduleExpression: 'cron(0 * * * ? *)',
      scheduleExpressionTimezone: 'America/Los_Angeles',
      flexibleTimeWindow: { mode: 'OFF' },
      state: 'ENABLED',
      target: {
        arn: pullPortfolioFn.functionArn,
        roleArn: schedulerRole.roleArn,
        retryPolicy: {
          maximumRetryAttempts: 2,
          maximumEventAgeInSeconds: 3600,
        },
        deadLetterConfig: { arn: scheduleDlq.queueArn },
      },
    });
    hourlySchedule.applyRemovalPolicy(cdk.RemovalPolicy.RETAIN);

    // ---------------------------------------------------------------- 3c alarms
    const alerts = new sns.Topic(this, 'AppAlerts', {
      topicName: 'fidelity-app-alerts',
      displayName: 'Fidelity pipeline alarms',
    });
    alerts.addSubscription(new subscriptions.EmailSubscription(alertEmail));
    const notify = new cwActions.SnsAction(alerts);

    const errors = new cloudwatch.Alarm(this, 'PullPortfolioErrors', {
      alarmName: 'PullFidelityPortfolio-errors',
      alarmDescription: 'PullFidelityPortfolio returned an error in the last hour.',
      metric: pullPortfolioFn.metricErrors({ period: cdk.Duration.hours(1), statistic: 'Sum' }),
      threshold: 1,
      evaluationPeriods: 1,
      comparisonOperator: cloudwatch.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
      treatMissingData: cloudwatch.TreatMissingData.NOT_BREACHING,
    });

    const missingRuns = new cloudwatch.Alarm(this, 'PullPortfolioMissingRuns', {
      alarmName: 'PullFidelityPortfolio-no-runs',
      alarmDescription: 'PullFidelityPortfolio has not run for 2 hours (schedule broken?).',
      metric: pullPortfolioFn.metricInvocations({ period: cdk.Duration.hours(2), statistic: 'Sum' }),
      threshold: 1,
      evaluationPeriods: 1,
      comparisonOperator: cloudwatch.ComparisonOperator.LESS_THAN_THRESHOLD,
      treatMissingData: cloudwatch.TreatMissingData.BREACHING,
    });

    const dlqMessages = new cloudwatch.Alarm(this, 'ScheduleDlqMessages', {
      alarmName: 'HourlyFidelitySnapshot-dlq',
      alarmDescription: 'The hourly schedule could not deliver to the Lambda after retries.',
      metric: scheduleDlq.metricApproximateNumberOfMessagesVisible({ period: cdk.Duration.minutes(5) }),
      threshold: 1,
      evaluationPeriods: 1,
      comparisonOperator: cloudwatch.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
      treatMissingData: cloudwatch.TreatMissingData.NOT_BREACHING,
    });

    for (const alarm of [errors, missingRuns, dlqMessages]) {
      alarm.addAlarmAction(notify);
      alarm.addOkAction(notify);
    }
  }
}
