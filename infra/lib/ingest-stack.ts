import * as path from 'node:path';
import * as cdk from 'aws-cdk-lib/core';
import * as iam from 'aws-cdk-lib/aws-iam';
import * as lambda from 'aws-cdk-lib/aws-lambda';
import * as logs from 'aws-cdk-lib/aws-logs';
import * as scheduler from 'aws-cdk-lib/aws-scheduler';
import * as secretsmanager from 'aws-cdk-lib/aws-secretsmanager';
import { PythonFunction } from '@aws-cdk/aws-lambda-python-alpha';
import { Construct } from 'constructs';

export class FidelityIngestStack extends cdk.Stack {
  constructor(scope: Construct, id: string, props?: cdk.StackProps) {
    super(scope, id, props);

    // -----------------------------------------------------------------------
    // Reference the existing secret — never create it.
    // -----------------------------------------------------------------------
    const _snaptradeSecret = secretsmanager.Secret.fromSecretNameV2(
      this,
      'SnaptradeSecret',
      'fidelity-pipeline/snaptrade',
    );

    // -----------------------------------------------------------------------
    // Reference the existing execution role — mutable: false so CDK never
    // adds inline policies to it.
    // -----------------------------------------------------------------------
    const executionRole = iam.Role.fromRoleArn(
      this,
      'TradingPipelineRole',
      `arn:aws:iam::${this.account}:role/TradingPipelineRole`,
      { mutable: false },
    );

    // -----------------------------------------------------------------------
    // Log group
    // Live: /aws/lambda/PullFidelityPortfolio, no retention period (INFINITE).
    // We define it explicitly with RETAIN so CDK never deletes it.
    // Passing it to the Lambda via the `logGroup` prop suppresses the CDK
    // auto-managed log group behaviour (feature flag
    // @aws-cdk/aws-lambda:useCdkManagedLogGroup).
    // -----------------------------------------------------------------------
    const logGroup = new logs.LogGroup(this, 'PullPortfolioLogGroup', {
      logGroupName: '/aws/lambda/PullFidelityPortfolio',
      retention: logs.RetentionDays.INFINITE,  // matches live: no expiry
      removalPolicy: cdk.RemovalPolicy.RETAIN,
    });

    // -----------------------------------------------------------------------
    // Lambda: PullFidelityPortfolio
    // Live: python3.15, arm64, 128 MB, 30 s timeout, 512 MB ephemeral,
    //       handler lambda_function.lambda_handler, env SNAPTRADE_SECRET_ID
    // -----------------------------------------------------------------------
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
      role: executionRole,
      logGroup: logGroup,
      // Bundle for linux/arm64 using Docker so native wheels match the runtime.
      // Note: public.ecr.aws/sam/build-python3.15 does not exist yet (runtime too
      // new). We use python:3.13-slim as the build container — snaptrade-python-sdk
      // is pure Python so there are no ABI-sensitive wheels to worry about.
      bundling: {
        platform: 'linux/arm64',
        image: cdk.DockerImage.fromRegistry('python:3.13-slim'),
        // python:3.13-slim has no rsync; use cp -au instead.
        command: [
          'bash', '-c',
          'pip install -r requirements.txt -t /asset-output && cp -au . /asset-output',
        ],
      },
    });

    // CloudFormation import requires a DeletionPolicy on every imported
    // resource. RETAIN also means deleting the stack never deletes the Lambda.
    pullPortfolioFn.applyRemovalPolicy(cdk.RemovalPolicy.RETAIN);

    // -----------------------------------------------------------------------
    // EventBridge Scheduler: HourlyFidelitySnapshot
    // Live: cron(0 * * * ? *), America/Los_Angeles, FlexibleTimeWindow OFF,
    //       MaximumRetryAttempts 0, MaximumEventAgeInSeconds 86400, ENABLED
    // Using L1 (CfnSchedule) so CloudFormation properties match exactly.
    // -----------------------------------------------------------------------
    const schedulerRoleArn =
      `arn:aws:iam::${this.account}:role/service-role/Amazon_EventBridge_Scheduler_LAMBDA_70c67dd07f`;

    const hourlySchedule = new scheduler.CfnSchedule(this, 'HourlyFidelitySnapshot', {
      name: 'HourlyFidelitySnapshot',
      scheduleExpression: 'cron(0 * * * ? *)',
      scheduleExpressionTimezone: 'America/Los_Angeles',
      flexibleTimeWindow: { mode: 'OFF' },
      state: 'ENABLED',
      target: {
        arn: pullPortfolioFn.functionArn,
        roleArn: schedulerRoleArn,
        retryPolicy: {
          maximumRetryAttempts: 0,
          maximumEventAgeInSeconds: 86400,
        },
      },
    });

    // Required for cdk import (see above).
    hourlySchedule.applyRemovalPolicy(cdk.RemovalPolicy.RETAIN);
  }
}
