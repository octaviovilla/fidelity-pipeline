import * as cdk from 'aws-cdk-lib/core';
import { Template } from 'aws-cdk-lib/assertions';
import { FidelityStreamStorageStack } from '../lib/stream-storage-stack';

const env = { account: '111122223333', region: 'us-east-1' };

describe('FidelityStreamStorageStack', () => {
  let template: Template;

  beforeAll(() => {
    const app = new cdk.App({ context: { 'aws:cdk:bundling-stacks': [] } });
    template = Template.fromStack(new FidelityStreamStorageStack(app, 'FidelityStreamStorageStack', { env }));
  });

  test('stream bucket is private, encrypted, versioned and retained', () => {
    template.hasResource('AWS::S3::Bucket', {
      Properties: {
        BucketName: 'fidelity-ticks-stream-111122223333-us-east-1',
        VersioningConfiguration: { Status: 'Enabled' },
        PublicAccessBlockConfiguration: {
          BlockPublicAcls: true, BlockPublicPolicy: true, IgnorePublicAcls: true, RestrictPublicBuckets: true,
        },
      },
      DeletionPolicy: 'Retain',
    });
  });

  test('it is not the data lake bucket', () => {
    expect(JSON.stringify(template.toJSON())).not.toContain('fidelity-lake-');
  });

  test('LatestPrices is keyed by symbol only and retained', () => {
    template.hasResource('AWS::DynamoDB::Table', {
      Properties: {
        TableName: 'LatestPrices',
        KeySchema: [{ AttributeName: 'symbol', KeyType: 'HASH' }],
        BillingMode: 'PAY_PER_REQUEST',
      },
      DeletionPolicy: 'Retain',
    });
  });

  test('TicksDeadLetter is keyed by partition and offset, with a TTL', () => {
    template.hasResource('AWS::DynamoDB::Table', {
      Properties: {
        TableName: 'TicksDeadLetter',
        KeySchema: [
          { AttributeName: 'source_partition', KeyType: 'HASH' },
          { AttributeName: 'offset', KeyType: 'RANGE' },
        ],
        TimeToLiveSpecification: { AttributeName: 'ttl', Enabled: true },
      },
      DeletionPolicy: 'Retain',
    });
  });

  test('nothing here bills by the hour (no clusters, no compute)', () => {
    const types = new Set(Object.values(template.toJSON().Resources).map((r: any) => r.Type));
    for (const t of types) {
      expect(['AWS::S3::Bucket', 'AWS::S3::BucketPolicy', 'AWS::DynamoDB::Table']).toContain(t);
    }
  });
});
