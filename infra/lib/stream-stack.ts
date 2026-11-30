import * as path from 'node:path';
import * as cdk from 'aws-cdk-lib/core';
import * as ec2 from 'aws-cdk-lib/aws-ec2';
import { Platform } from 'aws-cdk-lib/aws-ecr-assets';
import * as lambda from 'aws-cdk-lib/aws-lambda';
import * as scheduler from 'aws-cdk-lib/aws-scheduler';
import * as cloudwatch from 'aws-cdk-lib/aws-cloudwatch';
import * as cwActions from 'aws-cdk-lib/aws-cloudwatch-actions';
import * as sns from 'aws-cdk-lib/aws-sns';
import * as subscriptions from 'aws-cdk-lib/aws-sns-subscriptions';
import * as ecs from 'aws-cdk-lib/aws-ecs';
import * as iam from 'aws-cdk-lib/aws-iam';
import * as logs from 'aws-cdk-lib/aws-logs';
import * as secretsmanager from 'aws-cdk-lib/aws-secretsmanager';
import { Construct } from 'constructs';
import type { FidelityKafkaStack } from './kafka-stack';

/**
 * Number of Fargate stream tasks. 0 = built but not running (EC2 still streams).
 * Set to 1 since the 2026-11-24 direct handoff from EC2 (side-by-side run was
 * impossible: Alpaca's free data plan allows only one live connection per account).
 * Never set above 1: two streams would double-write every trade.
 */
export const STREAM_DESIRED_COUNT = 1;

export interface FidelityStreamStackProps extends cdk.StackProps {
  /** Where the missing-trades alarm emails. Defaults to vi.octavio11@gmail.com. */
  readonly alertEmail?: string;
  /**
   * Phase 2 (PLAN_KAFKA_EKS.md): when set, the stream also publishes each
   * flushed batch to market-ticks. Adds the producer IAM statement, the
   * shared Kafka security group, and MSK_BOOTSTRAP_SERVERS to the task.
   * Omit it and the stream runs exactly as before (DynamoDB only).
   */
  readonly kafka?: FidelityKafkaStack;
  /**
   * The cluster's IAM bootstrap broker string. MSK doesn't expose it as a
   * CloudFormation attribute, so it's looked up after the cluster exists
   * (aws kafka get-bootstrap-brokers) and passed in as CDK context
   * `mskBootstrapServers`. Empty = Kafka publishing stays off even if
   * `kafka` is set; the IAM and network access are still created, so it can
   * be switched on with a single redeploy.
   */
  readonly mskBootstrapServers?: string;
}

/**
 * Market stream: MarketStreamRole (S1) plus the Fargate service (S2).
 * The EC2 instance AlpacaMarketStream has been retired from this role: it no
 * longer trusts ec2.amazonaws.com and has no instance profile. Fargate (ECS) is
 * the sole writer.
 */
export class FidelityStreamStack extends cdk.Stack {
  public readonly role: iam.Role;

  constructor(scope: Construct, id: string, props?: FidelityStreamStackProps) {
    super(scope, id, props);

    const alertEmail = props?.alertEmail ?? 'vi.octavio11@gmail.com';
    // MarketTicks dropped 2026-11-28 after backup (MarketTicks-pre-retirement-20261128)
    // and the EC2 trust/instance-profile removal below; Fargate only writes V2.
    const ticksTableArns = ['MarketTicksV2'].map(
      (t) => `arn:aws:dynamodb:${this.region}:${this.account}:table/${t}`,
    );

    this.role = new iam.Role(this, 'MarketStreamRole', {
      roleName: 'MarketStreamRole',
      description: 'Least-privilege role for the Alpaca market stream',
      assumedBy: new iam.ServicePrincipal('ecs-tasks.amazonaws.com'),
    });

    this.role.addToPolicy(new iam.PolicyStatement({
      sid: 'WriteTicks',
      actions: ['dynamodb:PutItem', 'dynamodb:BatchWriteItem'],
      resources: ticksTableArns,
    }));

    // Phase 2: write to market-ticks (Connect, DescribeTopic, WriteData only;
    // no read, no consumer groups).
    if (props?.kafka) {
      this.role.addToPolicy(props.kafka.producerPolicyStatement);
    }

    secretsmanager.Secret
      .fromSecretNameV2(this, 'AlpacaSecret', 'fidelity-pipeline/alpaca')
      .grantRead(this.role);

    // ================================================================
    // S2: Fargate service (default VPC, public subnet, no inbound).
    // ================================================================
    const vpc = ec2.Vpc.fromLookup(this, 'DefaultVpc', { isDefault: true });

    const cluster = new ecs.Cluster(this, 'StreamCluster', {
      clusterName: 'fidelity-stream',
      vpc,
      containerInsightsV2: ecs.ContainerInsights.DISABLED,
    });

    const logGroup = new logs.LogGroup(this, 'StreamLogGroup', {
      logGroupName: '/ecs/market-stream',
      retention: logs.RetentionDays.ONE_MONTH,
      removalPolicy: cdk.RemovalPolicy.RETAIN,
    });

    const taskDef = new ecs.FargateTaskDefinition(this, 'StreamTaskDef', {
      family: 'market-stream',
      cpu: 256,
      memoryLimitMiB: 512,
      runtimePlatform: {
        cpuArchitecture: ecs.CpuArchitecture.ARM64,
        operatingSystemFamily: ecs.OperatingSystemFamily.LINUX,
      },
      taskRole: this.role,
    });

    taskDef.addContainer('stream', {
      containerName: 'stream',
      image: ecs.ContainerImage.fromAsset(path.join(__dirname, '../../src/market_stream'), {
        platform: Platform.LINUX_ARM64,
      }),
      environment: {
        AWS_REGION: this.region,
        TICKS_TABLE: 'MarketTicksV2',
        LEGACY_TICKS_TABLE: '',
        ALPACA_SECRET_ID: 'fidelity-pipeline/alpaca',
        // Phase 2: empty disables Kafka publishing in stream_alpaca.py.
        MSK_BOOTSTRAP_SERVERS: props?.kafka ? (props.mskBootstrapServers ?? '') : '',
        MARKET_TICKS_TOPIC: 'market-ticks',
      },
      logging: ecs.LogDrivers.awsLogs({ logGroup, streamPrefix: 'stream' }),
      stopTimeout: cdk.Duration.seconds(30),
    });

    const sg = new ec2.SecurityGroup(this, 'StreamSg', {
      vpc,
      securityGroupName: 'fidelity-stream-fargate',
      description: 'Fargate market stream: outbound only',
      allowAllOutbound: true,
    });

    const service = new ecs.FargateService(this, 'StreamService', {
      serviceName: 'market-stream',
      cluster,
      taskDefinition: taskDef,
      desiredCount: STREAM_DESIRED_COUNT,
      // Stop the old task before starting a new one, so two streams never run.
      minHealthyPercent: 0,
      maxHealthyPercent: 100,
      assignPublicIp: true,
      vpcSubnets: { subnetType: ec2.SubnetType.PUBLIC },
      // Phase 2: the shared Kafka client group lets the task reach the
      // brokers on 9098 (its self-referencing ingress rule). The stream's own
      // group stays as-is, with no inbound rules.
      securityGroups: props?.kafka ? [sg, props.kafka.clientSecurityGroup] : [sg],
      circuitBreaker: { rollback: true },
    });

    // ================================================================
    // Missing-trades alarm. During market hours (6:30 AM-1:00 PM PT
    // weekdays) the stream logs "Flushed N ticks" roughly every 2 s; a
    // 15-minute window with zero "Flushed" lines means the stream has
    // stopped saving trades even though the ECS task may still show RUNNING
    // (ECS only checks that the process is alive, not that it's working —
    // this is exactly the gap that let the Nov 24 connection-limit failure
    // run for ~20 min with the service reporting healthy).
    //
    // treatMissingData: BREACHING means the alarm also fires if the metric
    // has no data points at all (e.g. the task is down) — the behavior we
    // want during market hours. The alarm itself still EVALUATES around the
    // clock (CloudWatch alarms have no "active hours" concept), so outside
    // market hours it would otherwise notify on the overnight/weekend gap,
    // which is expected, not an incident. AlarmGate (below) solves this by
    // disabling the alarm's actions outside market hours, so it keeps
    // computing state but doesn't email you for the normal nightly gap.
    // ================================================================
    const flushedFilter = logGroup.addMetricFilter('FlushedMetricFilter', {
      metricName: 'TicksFlushed',
      metricNamespace: 'FidelityPipeline/Stream',
      filterPattern: logs.FilterPattern.literal('"Flushed"'),
      metricValue: '1',
    });
    const flushedMetric = flushedFilter.metric({ period: cdk.Duration.minutes(15), statistic: 'Sum' });

    const alerts = new sns.Topic(this, 'StreamAlerts', {
      topicName: 'fidelity-stream-alerts',
      displayName: 'Fidelity market stream alarms',
    });
    alerts.addSubscription(new subscriptions.EmailSubscription(alertEmail));

    const noTrades = new cloudwatch.Alarm(this, 'StreamNoTradesFlushed', {
      alarmName: 'market-stream-no-trades-flushed',
      alarmDescription: 'No trades saved to MarketTicksV2 for 15 minutes during market hours. Actions are disabled outside 6:30 AM-1:00 PM PT weekdays by AlarmGate.',
      metric: flushedMetric,
      threshold: 1,
      evaluationPeriods: 1,
      comparisonOperator: cloudwatch.ComparisonOperator.LESS_THAN_THRESHOLD,
      treatMissingData: cloudwatch.TreatMissingData.BREACHING,
      // Deployed "off" by default so a fresh deploy or a replacement of this
      // resource doesn't alarm immediately and sit that way until the next
      // weekday 6:25 AM AlarmGateEnable run. AlarmGate still owns the
      // steady-state on/off toggling after this initial deploy.
      actionsEnabled: false,
    });
    noTrades.addAlarmAction(new cwActions.SnsAction(alerts));

    new cdk.CfnOutput(this, 'StreamAlertsTopicArn', { value: alerts.topicArn });

    // ================================================================
    // AlarmGate: enable/disable noTrades' actions on the market-hours
    // boundary. Disabling actions leaves evaluation running (see
    // src/alarm_gate/lambda_function.py) so re-enabling at 6:25 AM always
    // starts clean rather than firing on a state the alarm latched into
    // overnight.
    //
    // Open 2-minute asymmetry: ENABLE fires 5 minutes before the market
    // opens (6:25) so the alarm is live for the 6:30 open; DISABLE fires at
    // 1:00 PM, the moment the market closes, when the stream's last trades
    // are still arriving. The alarm's own 15-minute window absorbs this —
    // it only evaluates on 0 flushes for 15 full minutes — so this does not
    // produce a false alarm in practice, but the margin is asymmetric by
    // design (headroom before open, none after close) and worth knowing if
    // the schedule ever needs adjusting.
    // ================================================================
    const gateLogGroup = new logs.LogGroup(this, 'AlarmGateLogGroup', {
      logGroupName: '/aws/lambda/AlarmGate',
      retention: logs.RetentionDays.ONE_MONTH,
      removalPolicy: cdk.RemovalPolicy.RETAIN,
    });

    const gateRole = new iam.Role(this, 'AlarmGateRole', {
      roleName: 'AlarmGateRole',
      description: 'Least-privilege execution role for AlarmGate',
      assumedBy: new iam.ServicePrincipal('lambda.amazonaws.com'),
    });
    gateRole.addToPolicy(new iam.PolicyStatement({
      sid: 'ToggleStreamAlarmOnly',
      actions: ['cloudwatch:EnableAlarmActions', 'cloudwatch:DisableAlarmActions'],
      // Scoped to this one alarm, not every alarm in the account.
      resources: [noTrades.alarmArn],
    }));
    gateRole.addToPolicy(new iam.PolicyStatement({
      sid: 'WriteOwnLogs',
      actions: ['logs:CreateLogStream', 'logs:PutLogEvents'],
      resources: [gateLogGroup.logGroupArn, `${gateLogGroup.logGroupArn}:*`],
    }));

    const gateFn = new lambda.Function(this, 'AlarmGate', {
      functionName: 'AlarmGate',
      runtime: lambda.Runtime.PYTHON_3_15,
      architecture: lambda.Architecture.ARM_64,
      handler: 'lambda_function.lambda_handler',
      code: lambda.Code.fromAsset(path.join(__dirname, '../../src/alarm_gate')),
      memorySize: 128,
      timeout: cdk.Duration.seconds(15),
      role: gateRole,
      logGroup: gateLogGroup,
    });

    const gateSchedulerRole = new iam.Role(this, 'AlarmGateSchedulerRole', {
      roleName: 'AlarmGateSchedulerRole',
      assumedBy: new iam.ServicePrincipal('scheduler.amazonaws.com', {
        conditions: { StringEquals: { 'aws:SourceAccount': this.account } },
      }),
    });
    gateFn.grantInvoke(gateSchedulerRole);

    const gateSchedule = (id: string, name: string, cron: string, action: 'enable' | 'disable') =>
      new scheduler.CfnSchedule(this, id, {
        name,
        scheduleExpression: cron,
        scheduleExpressionTimezone: 'America/Los_Angeles',
        flexibleTimeWindow: { mode: 'OFF' },
        state: 'ENABLED',
        target: {
          arn: gateFn.functionArn,
          roleArn: gateSchedulerRole.roleArn,
          input: JSON.stringify({ alarm_name: noTrades.alarmName, action }),
          retryPolicy: { maximumRetryAttempts: 2, maximumEventAgeInSeconds: 600 },
        },
      });

    // 6:25 AM PT weekdays: re-enable 5 min before the 6:30 open.
    gateSchedule('AlarmGateEnable', 'StreamAlarmEnableMarketOpen',
      'cron(25 6 ? * MON-FRI *)', 'enable');
    // 1:00 PM PT weekdays: disable at the close.
    gateSchedule('AlarmGateDisable', 'StreamAlarmDisableMarketClose',
      'cron(0 13 ? * MON-FRI *)', 'disable');
  }
}
