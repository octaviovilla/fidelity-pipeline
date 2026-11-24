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
        // ECR Public mirror of the Docker Official Image: no Docker Hub
        // anonymous pull limit in CodeBuild.
        image: cdk.DockerImage.fromRegistry('public.ecr.aws/docker/library/python:3.13-slim'),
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

    // ================================================================
    // §17.6 ValuePortfolio: value holdings with live Alpaca prices every
    // 15 min during market hours; save to PortfolioValuations.
    // ================================================================
    const tableArn = (name: string) =>
      `arn:aws:dynamodb:${this.region}:${this.account}:table/${name}`;

    const valueLogGroup = new logs.LogGroup(this, 'ValuePortfolioLogGroup', {
      logGroupName: '/aws/lambda/ValuePortfolio',
      retention: logs.RetentionDays.THREE_MONTHS,
      removalPolicy: cdk.RemovalPolicy.RETAIN,
    });

    const valueRole = new iam.Role(this, 'ValuePortfolioRole', {
      roleName: 'ValuePortfolioRole',
      description: 'Least-privilege execution role for ValuePortfolio',
      assumedBy: new iam.ServicePrincipal('lambda.amazonaws.com'),
    });
    valueRole.addToPolicy(new iam.PolicyStatement({
      sid: 'ReadHoldings',
      actions: ['dynamodb:Scan', 'dynamodb:Query'],
      resources: [tableArn('FidelityHoldings')],
    }));
    valueRole.addToPolicy(new iam.PolicyStatement({
      sid: 'ReadTicks',
      actions: ['dynamodb:Query'],
      resources: [tableArn('MarketTicksV2')],
    }));
    valueRole.addToPolicy(new iam.PolicyStatement({
      sid: 'WriteValuations',
      actions: ['dynamodb:PutItem'],
      resources: [tableArn('PortfolioValuations')],
    }));
    valueRole.addToPolicy(new iam.PolicyStatement({
      sid: 'WriteOwnLogs',
      actions: ['logs:CreateLogStream', 'logs:PutLogEvents'],
      resources: [valueLogGroup.logGroupArn, `${valueLogGroup.logGroupArn}:*`],
    }));

    // boto3 is in the Lambda runtime, so no bundling/Docker is needed.
    const valueFn = new lambda.Function(this, 'ValuePortfolio', {
      functionName: 'ValuePortfolio',
      runtime: lambda.Runtime.PYTHON_3_15,
      architecture: lambda.Architecture.ARM_64,
      handler: 'lambda_function.lambda_handler',
      code: lambda.Code.fromAsset(path.join(__dirname, '../../src/value_portfolio')),
      memorySize: 256,
      timeout: cdk.Duration.seconds(60),
      environment: {
        HOLDINGS_TABLE: 'FidelityHoldings',
        TICKS_TABLE: 'MarketTicksV2',
        VALUATIONS_TABLE: 'PortfolioValuations',
        STALE_MINUTES: '15',
      },
      role: valueRole,
      logGroup: valueLogGroup,
    });

    const valueSchedulerRole = new iam.Role(this, 'ValuePortfolioSchedulerRole', {
      roleName: 'ValuePortfolioSchedulerRole',
      assumedBy: new iam.ServicePrincipal('scheduler.amazonaws.com', {
        conditions: { StringEquals: { 'aws:SourceAccount': this.account } },
      }),
    });
    valueFn.grantInvoke(valueSchedulerRole);

    // Every 15 min, 6:00–13:45 PT on weekdays (market 6:30–1:00 + one run after close).
    new scheduler.CfnSchedule(this, 'ValuePortfolioMarketHours', {
      name: 'ValuePortfolioMarketHours',
      scheduleExpression: 'cron(0/15 6-13 ? * MON-FRI *)',
      scheduleExpressionTimezone: 'America/Los_Angeles',
      flexibleTimeWindow: { mode: 'OFF' },
      state: 'ENABLED',
      target: {
        arn: valueFn.functionArn,
        roleArn: valueSchedulerRole.roleArn,
        retryPolicy: { maximumRetryAttempts: 1, maximumEventAgeInSeconds: 600 },
      },
    });

    const valueErrors = new cloudwatch.Alarm(this, 'ValuePortfolioErrors', {
      alarmName: 'ValuePortfolio-errors',
      alarmDescription: 'ValuePortfolio returned an error in the last hour.',
      metric: valueFn.metricErrors({ period: cdk.Duration.hours(1), statistic: 'Sum' }),
      threshold: 1,
      evaluationPeriods: 1,
      comparisonOperator: cloudwatch.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
      treatMissingData: cloudwatch.TreatMissingData.NOT_BREACHING,
    });
    valueErrors.addAlarmAction(notify);
    valueErrors.addOkAction(notify);
  }
}
