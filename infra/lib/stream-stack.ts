import * as path from 'node:path';
import * as cdk from 'aws-cdk-lib/core';
import * as ec2 from 'aws-cdk-lib/aws-ec2';
import { Platform } from 'aws-cdk-lib/aws-ecr-assets';
import * as ecs from 'aws-cdk-lib/aws-ecs';
import * as iam from 'aws-cdk-lib/aws-iam';
import * as logs from 'aws-cdk-lib/aws-logs';
import * as secretsmanager from 'aws-cdk-lib/aws-secretsmanager';
import { Construct } from 'constructs';

/**
 * Number of Fargate stream tasks. 0 = built but not running (EC2 still streams).
 * Step S2c: set to 1 to run alongside EC2 for a trading day.
 * Step S2d: keep 1 and stop the EC2 service.
 * Never set above 1: two streams would double-write every trade.
 */
export const STREAM_DESIRED_COUNT = 1;

/**
 * Market stream: MarketStreamRole (S1) plus the Fargate service (S2).
 * The EC2 instance AlpacaMarketStream isn't managed here; it keeps using
 * MarketStreamInstanceProfile until it is retired.
 */
export class FidelityStreamStack extends cdk.Stack {
  public readonly role: iam.Role;

  constructor(scope: Construct, id: string, props?: cdk.StackProps) {
    super(scope, id, props);

    // Both tables during the move to MarketTicksV2; drop MarketTicks after cutover.
    const ticksTableArns = ['MarketTicks', 'MarketTicksV2'].map(
      (t) => `arn:aws:dynamodb:${this.region}:${this.account}:table/${t}`,
    );

    this.role = new iam.Role(this, 'MarketStreamRole', {
      roleName: 'MarketStreamRole',
      description: 'Least-privilege role for the Alpaca market stream',
      assumedBy: new iam.CompositePrincipal(
        new iam.ServicePrincipal('ec2.amazonaws.com'),
        new iam.ServicePrincipal('ecs-tasks.amazonaws.com'),
      ),
    });

    this.role.addToPolicy(new iam.PolicyStatement({
      sid: 'WriteTicks',
      actions: ['dynamodb:PutItem', 'dynamodb:BatchWriteItem'],
      resources: ticksTableArns,
    }));

    secretsmanager.Secret
      .fromSecretNameV2(this, 'AlpacaSecret', 'fidelity-pipeline/alpaca')
      .grantRead(this.role);

    new iam.CfnInstanceProfile(this, 'MarketStreamInstanceProfile', {
      instanceProfileName: 'MarketStreamInstanceProfile',
      roles: [this.role.roleName],
    });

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

    new ecs.FargateService(this, 'StreamService', {
      serviceName: 'market-stream',
      cluster,
      taskDefinition: taskDef,
      desiredCount: STREAM_DESIRED_COUNT,
      // Stop the old task before starting a new one, so two streams never run.
      minHealthyPercent: 0,
      maxHealthyPercent: 100,
      assignPublicIp: true,
      vpcSubnets: { subnetType: ec2.SubnetType.PUBLIC },
      securityGroups: [sg],
      circuitBreaker: { rollback: true },
    });
  }
}
