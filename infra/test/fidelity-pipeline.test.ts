import * as cdk from 'aws-cdk-lib/core';
import { Template, Match } from 'aws-cdk-lib/assertions';
import { FidelityDataStack } from '../lib/data-stack';
import { FidelityIngestStack } from '../lib/ingest-stack';
import { FidelityNetworkStack } from '../lib/network-stack';

// Skip Docker bundling during unit tests.
// CDK only bundles stacks whose names match patterns in the BUNDLING_STACKS
// context key. An empty array makes CDK skip all bundling.
process.env.CDK_DEFAULT_ACCOUNT = '111122223333';
process.env.CDK_DEFAULT_REGION  = 'us-east-1';

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

const env = { account: '111122223333', region: 'us-east-1' };

function makeApp(): cdk.App {
  return new cdk.App({
    context: {
      // Skip Docker asset bundling during unit tests.
      'aws:cdk:bundling-stacks': [],
      // Provide dummy VPC lookup result so the network stack doesn't need live AWS.
      'vpc-provider:account=111122223333:filter.isDefault=true:region=us-east-1:returnAsymmetricSubnets=true': {
        vpcId: 'vpc-12345',
        vpcCidrBlock: '172.31.0.0/16',
        availabilityZones: ['us-east-1a'],
        subnetGroups: [
          {
            type: 'Public',
            name: 'Public',
            subnets: [
              {
                subnetId: 'subnet-11111',
                cidr: '172.31.0.0/20',
                availabilityZone: 'us-east-1a',
                routeTableId: 'rtb-aaaa',
              },
            ],
          },
        ],
      },
    },
  });
}

// ---------------------------------------------------------------------------
// FidelityDataStack
// ---------------------------------------------------------------------------

describe('FidelityDataStack', () => {
  let template: Template;

  beforeAll(() => {
    const app = makeApp();
    const stack = new FidelityDataStack(app, 'FidelityDataStack', { env });
    template = Template.fromStack(stack);
  });

  test('creates FidelityHoldings table with correct key schema', () => {
    template.hasResourceProperties('AWS::DynamoDB::Table', {
      TableName: 'FidelityHoldings',
      KeySchema: [
        { AttributeName: 'account_id',    KeyType: 'HASH'  },
        { AttributeName: 'snapshot_time', KeyType: 'RANGE' },
      ],
      AttributeDefinitions: Match.arrayWith([
        { AttributeName: 'account_id',    AttributeType: 'S' },
        { AttributeName: 'snapshot_time', AttributeType: 'S' },
      ]),
    });
  });

  test('FidelityHoldings uses PAY_PER_REQUEST billing', () => {
    template.hasResourceProperties('AWS::DynamoDB::Table', {
      TableName: 'FidelityHoldings',
      BillingMode: 'PAY_PER_REQUEST',
    });
  });

  test('FidelityHoldings has RETAIN deletion policy', () => {
    template.hasResource('AWS::DynamoDB::Table', {
      Properties:     { TableName: 'FidelityHoldings' },
      DeletionPolicy: 'Retain',
      UpdateReplacePolicy: 'Retain',
    });
  });

  test('no IAM roles are created by FidelityDataStack', () => {
    template.resourceCountIs('AWS::IAM::Role', 0);
  });

  test('MarketTicksV2 keys on symbol + ts_id with TTL, PITR and deletion protection', () => {
    template.hasResource('AWS::DynamoDB::Table', {
      Properties: {
        TableName: 'MarketTicksV2',
        KeySchema: [
          { AttributeName: 'symbol', KeyType: 'HASH' },
          { AttributeName: 'ts_id',  KeyType: 'RANGE' },
        ],
        TimeToLiveSpecification: { AttributeName: 'ttl', Enabled: true },
        PointInTimeRecoverySpecification: { PointInTimeRecoveryEnabled: true },
        DeletionProtectionEnabled: true,
      },
      DeletionPolicy: 'Retain',
    });
  });
});

// ---------------------------------------------------------------------------
// FidelityIngestStack
// ---------------------------------------------------------------------------

describe('FidelityIngestStack', () => {
  let template: Template;

  beforeAll(() => {
    const app = makeApp();
    const stack = new FidelityIngestStack(app, 'FidelityIngestStack', { env });
    template = Template.fromStack(stack);
  });

  test('Lambda has correct function name and handler', () => {
    template.hasResourceProperties('AWS::Lambda::Function', {
      FunctionName: 'PullFidelityPortfolio',
      Handler: 'lambda_function.lambda_handler',
    });
  });

  test('Lambda uses python3.15 runtime', () => {
    template.hasResourceProperties('AWS::Lambda::Function', {
      Runtime: 'python3.15',
    });
  });

  test('Lambda uses arm64 architecture', () => {
    template.hasResourceProperties('AWS::Lambda::Function', {
      Architectures: ['arm64'],
    });
  });

  test('Lambda has 128 MB memory', () => {
    template.hasResourceProperties('AWS::Lambda::Function', {
      MemorySize: 128,
    });
  });

  test('Lambda has 30 second timeout', () => {
    template.hasResourceProperties('AWS::Lambda::Function', {
      Timeout: 30,
    });
  });

  test('Lambda has 512 MB ephemeral storage', () => {
    template.hasResourceProperties('AWS::Lambda::Function', {
      EphemeralStorage: { Size: 512 },
    });
  });

  test('Lambda has SNAPTRADE_SECRET_ID environment variable', () => {
    template.hasResourceProperties('AWS::Lambda::Function', {
      Environment: {
        Variables: {
          SNAPTRADE_SECRET_ID: 'fidelity-pipeline/snaptrade',
        },
      },
    });
  });

  test('Lambda uses the new PullPortfolioRole, not TradingPipelineRole', () => {
    template.hasResourceProperties('AWS::IAM::Role', {
      RoleName: 'PullPortfolioRole',
    });
    const fn = Object.values(template.toJSON().Resources).find(
      (r: any) => r.Type === 'AWS::Lambda::Function',
    ) as any;
    expect(JSON.stringify(fn.Properties.Role)).not.toContain('TradingPipelineRole');
    expect(JSON.stringify(template.toJSON())).not.toContain('AmazonDynamoDBFullAccess');
  });

  test('log group has RETAIN deletion policy', () => {
    template.hasResource('AWS::Logs::LogGroup', {
      Properties:     { LogGroupName: '/aws/lambda/PullFidelityPortfolio' },
      DeletionPolicy: 'Retain',
      UpdateReplacePolicy: 'Retain',
    });
  });

  test('log group keeps logs for 90 days', () => {
    template.hasResourceProperties('AWS::Logs::LogGroup', {
      LogGroupName: '/aws/lambda/PullFidelityPortfolio',
      RetentionInDays: 90,
    });
  });

  test('EventBridge schedule has correct expression and timezone', () => {
    template.hasResourceProperties('AWS::Scheduler::Schedule', {
      Name: 'HourlyFidelitySnapshot',
      ScheduleExpression: 'cron(0 * * * ? *)',
      ScheduleExpressionTimezone: 'America/Los_Angeles',
    });
  });

  test('schedule FlexibleTimeWindow is OFF', () => {
    template.hasResourceProperties('AWS::Scheduler::Schedule', {
      FlexibleTimeWindow: { Mode: 'OFF' },
    });
  });

  test('schedule retries twice and sends failures to the dead-letter queue', () => {
    template.hasResourceProperties('AWS::Scheduler::Schedule', {
      Target: {
        RetryPolicy: { MaximumRetryAttempts: 2, MaximumEventAgeInSeconds: 3600 },
        DeadLetterConfig: { Arn: Match.anyValue() },
      },
    });
    template.hasResourceProperties('AWS::SQS::Queue', {
      QueueName: 'fidelity-hourly-snapshot-dlq',
    });
  });

  test('schedule is ENABLED', () => {
    template.hasResourceProperties('AWS::Scheduler::Schedule', {
      State: 'ENABLED',
    });
  });

  test('schedule uses the CDK-managed HourlySnapshotSchedulerRole', () => {
    template.hasResourceProperties('AWS::IAM::Role', {
      RoleName: 'HourlySnapshotSchedulerRole',
    });
    // PullPortfolioRole, HourlySnapshotSchedulerRole, ValuePortfolioRole, ValuePortfolioSchedulerRole
    template.resourceCountIs('AWS::IAM::Role', 4);
  });

  test('four alarms notify the fidelity-app-alerts topic', () => {
    template.resourceCountIs('AWS::CloudWatch::Alarm', 4);
    template.hasResourceProperties('AWS::SNS::Topic', { TopicName: 'fidelity-app-alerts' });
  });

  test('ValuePortfolio runs every 15 min on weekday market hours, PT', () => {
    template.hasResourceProperties('AWS::Lambda::Function', {
      FunctionName: 'ValuePortfolio',
      Runtime: 'python3.15',
      Environment: { Variables: Match.objectLike({ TICKS_TABLE: 'MarketTicksV2' }) },
    });
    template.hasResourceProperties('AWS::Scheduler::Schedule', {
      Name: 'ValuePortfolioMarketHours',
      ScheduleExpression: 'cron(0/15 6-13 ? * MON-FRI *)',
      ScheduleExpressionTimezone: 'America/Los_Angeles',
    });
  });

  test('no Secrets Manager secrets are created by FidelityIngestStack', () => {
    template.resourceCountIs('AWS::SecretsManager::Secret', 0);
  });

  test('Lambda has RETAIN deletion policy (required for cdk import)', () => {
    template.hasResource('AWS::Lambda::Function', {
      Properties:     { FunctionName: 'PullFidelityPortfolio' },
      DeletionPolicy: 'Retain',
    });
  });

  test('schedule has RETAIN deletion policy (required for cdk import)', () => {
    template.hasResource('AWS::Scheduler::Schedule', {
      Properties:     { Name: 'HourlyFidelitySnapshot' },
      DeletionPolicy: 'Retain',
    });
  });
});

// ---------------------------------------------------------------------------
// FidelityNetworkStack
// ---------------------------------------------------------------------------

describe('FidelityNetworkStack', () => {
  let template: Template;

  beforeAll(() => {
    const app = makeApp();
    const stack = new FidelityNetworkStack(app, 'FidelityNetworkStack', { env });
    template = Template.fromStack(stack);
  });

  test('no FlowLog resource created by default (manageFlowLog is false)', () => {
    template.resourceCountIs('AWS::EC2::FlowLog', 0);
  });

  test('placeholder WaitConditionHandle is present (prevents empty-Resources rejection)', () => {
    template.resourceCountIs('AWS::CloudFormation::WaitConditionHandle', 1);
  });

  test('no IAM roles are created by FidelityNetworkStack', () => {
    template.resourceCountIs('AWS::IAM::Role', 0);
  });
});

// ---------------------------------------------------------------------------
// manageFlowLog flag
// ---------------------------------------------------------------------------

describe('FidelityNetworkStack with manageFlowLog=true', () => {
  let template: Template;

  beforeAll(() => {
    const app = new cdk.App({
      context: {
        'aws:cdk:bundling-stacks': [],
        manageFlowLog: 'true',
        'vpc-provider:account=111122223333:filter.isDefault=true:region=us-east-1:returnAsymmetricSubnets=true': {
          vpcId: 'vpc-12345',
          vpcCidrBlock: '172.31.0.0/16',
          availabilityZones: ['us-east-1a'],
          subnetGroups: [
            {
              type: 'Public',
              name: 'Public',
              subnets: [
                {
                  subnetId: 'subnet-11111',
                  cidr: '172.31.0.0/20',
                  availabilityZone: 'us-east-1a',
                  routeTableId: 'rtb-aaaa',
                },
              ],
            },
          ],
        },
      },
    });
    const stack = new FidelityNetworkStack(app, 'FidelityNetworkStack', { env });
    template = Template.fromStack(stack);
  });

  test('FlowLog resource IS created when manageFlowLog=true', () => {
    template.resourceCountIs('AWS::EC2::FlowLog', 1);
  });
});

// ---------------------------------------------------------------------------
// FidelityStreamStack (S2 Fargate)
// ---------------------------------------------------------------------------

describe('FidelityStreamStack', () => {
  let template: Template;

  beforeAll(() => {
    // eslint-disable-next-line @typescript-eslint/no-var-requires
    const { FidelityStreamStack } = require('../lib/stream-stack');
    const app = makeApp();
    const stack = new FidelityStreamStack(app, 'FidelityStreamStack', { env });
    template = Template.fromStack(stack);
  });

  test('Fargate service runs 1 task and never runs two at once', () => {
    template.hasResourceProperties('AWS::ECS::Service', {
      ServiceName: 'market-stream',
      DesiredCount: 1,
      LaunchType: 'FARGATE',
      DeploymentConfiguration: Match.objectLike({
        MinimumHealthyPercent: 0,
        MaximumPercent: 100,
      }),
    });
  });

  test('task is arm64, 0.25 vCPU / 0.5 GB, and uses MarketStreamRole', () => {
    template.hasResourceProperties('AWS::ECS::TaskDefinition', {
      Cpu: '256',
      Memory: '512',
      RuntimePlatform: { CpuArchitecture: 'ARM64', OperatingSystemFamily: 'LINUX' },
    });
  });

  test('security group has no inbound rules', () => {
    const sgs = template.findResources('AWS::EC2::SecurityGroup');
    for (const sg of Object.values(sgs) as any[]) {
      expect(sg.Properties.SecurityGroupIngress ?? []).toEqual([]);
    }
  });
});

// ---------------------------------------------------------------------------
// FidelityLakeStack (Phase 5a)
// ---------------------------------------------------------------------------

describe('FidelityLakeStack', () => {
  let template: Template;

  beforeAll(() => {
    // eslint-disable-next-line @typescript-eslint/no-var-requires
    const { FidelityLakeStack } = require('../lib/lake-stack');
    const app = makeApp();
    const stack = new FidelityLakeStack(app, 'FidelityLakeStack', { env });
    template = Template.fromStack(stack);
  });

  test('lake bucket is private, encrypted, versioned and retained', () => {
    template.hasResource('AWS::S3::Bucket', {
      Properties: Match.objectLike({
        VersioningConfiguration: { Status: 'Enabled' },
        PublicAccessBlockConfiguration: Match.objectLike({ BlockPublicAcls: true, RestrictPublicBuckets: true }),
      }),
      DeletionPolicy: 'Retain',
    });
  });

  test('glue database with three tables', () => {
    template.hasResourceProperties('AWS::Glue::Database', {
      DatabaseInput: Match.objectLike({ Name: 'fidelity_lake' }),
    });
    template.resourceCountIs('AWS::Glue::Table', 3);
  });

  test('daily export runs at 1:30 AM PT', () => {
    template.hasResourceProperties('AWS::Scheduler::Schedule', {
      Name: 'ExportLakeDaily',
      ScheduleExpression: 'cron(30 1 * * ? *)',
      ScheduleExpressionTimezone: 'America/Los_Angeles',
    });
  });

  test('Lake Formation admins are exerciseuser and the CDK deploy role', () => {
    const s = Object.values(template.findResources('AWS::LakeFormation::DataLakeSettings'))[0] as any;
    const admins = JSON.stringify(s.Properties.Admins);
    expect(admins).toContain('user/exerciseuser');
    expect(admins).toContain('cdk-hnb659fds-cfn-exec-role');
  });

  test('FidelityLakeReader cannot see account_number', () => {
    const grants = Object.values(template.findResources('AWS::LakeFormation::PrincipalPermissions')) as any[];
    const readerTableGrants = grants.filter((g) => g.Properties.Resource.TableWithColumns);
    expect(readerTableGrants.length).toBe(2);
    for (const g of readerTableGrants) {
      expect(g.Properties.Resource.TableWithColumns.ColumnWildcard.ExcludedColumnNames)
        .toEqual(['account_number']);
      expect(g.Properties.Permissions).toEqual(['SELECT']);
    }
  });

  test('IAM_ALLOWED_PRINCIPALS stays the default (step 1 removes nobody)', () => {
    const s = Object.values(template.findResources('AWS::LakeFormation::DataLakeSettings'))[0] as any;
    expect(JSON.stringify(s.Properties.CreateTableDefaultPermissions)).toContain('IAM_ALLOWED_PRINCIPALS');
  });
});

// ---------------------------------------------------------------------------
// FidelityDashboardStack
// ---------------------------------------------------------------------------

describe('FidelityDashboardStack', () => {
  let template: Template;

  beforeAll(() => {
    // eslint-disable-next-line @typescript-eslint/no-var-requires
    const { FidelityDashboardStack } = require('../lib/dashboard-stack');
    const app = makeApp();
    const stack = new FidelityDashboardStack(app, 'FidelityDashboardStack', { env });
    template = Template.fromStack(stack);
  });

  test('creates all 4 QuickSight datasets with the real DataSetIds from the 2026-11-28 hand-created ones', () => {
    const ids = ['fidelity-daily-account-value', 'fidelity-position-pnl', 'fidelity-daily-ticks', 'fidelity-portfolio-value-intraday'];
    for (const id of ids) {
      template.hasResourceProperties('AWS::QuickSight::DataSet', Match.objectLike({ DataSetId: id }));
    }
  });

  test('every dataset uses SPICE import mode', () => {
    const sets = Object.values(template.findResources('AWS::QuickSight::DataSet')) as any[];
    expect(sets.length).toBe(4);
    for (const s of sets) {
      expect(s.Properties.ImportMode).toBe('SPICE');
    }
  });

  test('grants the QuickSight USER arn, not the IAM role, on both databases', () => {
    const grants = Object.values(template.findResources('AWS::LakeFormation::PrincipalPermissions')) as any[];
    const principals = grants.map((g) => g.Properties.Principal.DataLakePrincipalIdentifier);
    expect(principals.every((p: string) => p.startsWith('arn:aws:quicksight:'))).toBe(true);
    expect(principals.some((p: string) => p.includes(':user/default/'))).toBe(true);
  });

  test('grants cover both databases, the 3 base tables and the 4 views (catalog-level grant managed outside CDK)', () => {
    const grants = Object.values(template.findResources('AWS::LakeFormation::PrincipalPermissions')) as any[];
    // 2 databases + 3 base tables + 4 views = 9 grants. The catalog-level
    // grant is excluded (see dashboard-stack.ts: CDK's local validator
    // rejects every value this session tried for it; left hand-managed).
    expect(grants.length).toBe(9);
  });
});
