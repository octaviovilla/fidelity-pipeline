import * as cdk from 'aws-cdk-lib/core';
import { Template, Match } from 'aws-cdk-lib/assertions';
import { FidelityStreamIcebergStack } from '../lib/stream-iceberg-stack';

const env = { account: '111122223333', region: 'us-east-1' };
const BUCKET = 'fidelity-ticks-stream-111122223333-us-east-1';

describe('FidelityStreamIcebergStack', () => {
  let template: Template;

  beforeAll(() => {
    const app = new cdk.App({ context: { 'aws:cdk:bundling-stacks': [] } });
    template = Template.fromStack(new FidelityStreamIcebergStack(app, 'FidelityStreamIcebergStack', { env }));
  });

  test('creates the fidelity_stream database', () => {
    template.hasResourceProperties('AWS::Glue::Database', {
      DatabaseInput: { Name: 'fidelity_stream' },
    });
  });

  test('raw_ticks reads the consumer files with dt and hour partition projection', () => {
    template.hasResourceProperties('AWS::Glue::Table', {
      DatabaseName: 'fidelity_stream',
      TableInput: Match.objectLike({
        Name: 'raw_ticks',
        PartitionKeys: [{ Name: 'dt', Type: 'string' }, { Name: 'hour', Type: 'string' }],
        Parameters: Match.objectLike({
          'projection.enabled': 'true',
          'projection.hour.range': '0,23',
          'storage.location.template': `s3://${BUCKET}/raw/ticks/dt=\${dt}/hour=\${hour}/`,
        }),
        StorageDescriptor: Match.objectLike({ Location: `s3://${BUCKET}/raw/ticks/` }),
      }),
    });
  });

  test('workgroup uses Athena engine version 3 (needed for MERGE INTO) and the stream bucket', () => {
    template.hasResourceProperties('AWS::Athena::WorkGroup', {
      Name: 'fidelity-stream',
      WorkGroupConfiguration: Match.objectLike({
        EnforceWorkGroupConfiguration: true,
        EngineVersion: { SelectedEngineVersion: 'Athena engine version 3' },
        ResultConfiguration: { OutputLocation: `s3://${BUCKET}/athena-results/` },
      }),
    });
  });

  test('Lambda points at the Iceberg location in the stream bucket', () => {
    template.hasResourceProperties('AWS::Lambda::Function', {
      FunctionName: 'IcebergMerge',
      Environment: {
        Variables: Match.objectLike({
          WORKGROUP: 'fidelity-stream',
          ICEBERG_LOCATION: `s3://${BUCKET}/iceberg/market_ticks/`,
        }),
      },
    });
  });

  test('merge runs every 15 min in market hours, maintenance nightly, Pacific time', () => {
    template.hasResourceProperties('AWS::Scheduler::Schedule', {
      Name: 'IcebergMergeMarketHours',
      ScheduleExpression: 'cron(0/15 6-13 ? * MON-FRI *)',
      ScheduleExpressionTimezone: 'America/Los_Angeles',
      Target: Match.objectLike({ Input: '{"action":"merge"}' }),
    });
    template.hasResourceProperties('AWS::Scheduler::Schedule', {
      Name: 'IcebergMaintainNightly',
      Target: Match.objectLike({ Input: '{"action":"maintain"}' }),
    });
  });

  test('the merge role can read raw ticks but not write them, and has no access to the data lake', () => {
    const policy = JSON.stringify(template.findResources('AWS::IAM::Policy'));
    expect(policy).not.toContain('fidelity-lake-');
    const statements = Object.values(template.findResources('AWS::IAM::Policy'))
      .flatMap((p: any) => p.Properties.PolicyDocument.Statement);
    const raw = statements.find((s: any) => s.Sid === 'ReadRawTicks');
    expect(raw.Action).toBe('s3:GetObject');
    const actionsOf = (s: any): string[] => ([] as string[]).concat(s.Action);
    const writes = statements.filter((s: any) => actionsOf(s).includes('s3:PutObject'));
    expect(JSON.stringify(writes)).not.toContain('raw/ticks');
  });
});
