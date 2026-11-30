import * as cdk from 'aws-cdk-lib/core';
import * as dynamodb from 'aws-cdk-lib/aws-dynamodb';
import * as s3 from 'aws-cdk-lib/aws-s3';
import { Construct } from 'constructs';

/**
 * Storage the Kafka consumer writes to (PLAN_KAFKA_EKS.md section 16).
 *
 * Kept separate from the Kafka and EKS stacks, and RETAINED, so the data
 * survives tearing those down. Nothing here bills by the hour: S3 and the
 * two on-demand tables cost only for what's stored and written.
 *
 *   - Stream bucket: raw validated ticks (raw/ticks/), rejected records
 *     (rejected/), and later the Iceberg table (iceberg/). Not the data lake
 *     bucket, which stays untouched.
 *   - LatestPrices: one row per symbol, the newest trade seen. ValuePortfolio
 *     can read ~30 rows instead of querying MarketTicksV2 per symbol.
 *   - TicksDeadLetter: records that failed validation, with the reason.
 *
 * The consumer no longer writes MarketTicksV2, so live trades (Phase 2) are
 * written to DynamoDB only once, by the stream.
 */
export class FidelityStreamStorageStack extends cdk.Stack {
  public readonly bucket: s3.Bucket;
  public readonly latestPrices: dynamodb.Table;
  public readonly deadLetter: dynamodb.Table;

  constructor(scope: Construct, id: string, props?: cdk.StackProps) {
    super(scope, id, props);

    this.bucket = new s3.Bucket(this, 'StreamBucket', {
      bucketName: `fidelity-ticks-stream-${this.account}-${this.region}`,
      blockPublicAccess: s3.BlockPublicAccess.BLOCK_ALL,
      encryption: s3.BucketEncryption.S3_MANAGED,
      enforceSSL: true,
      versioned: true,
      removalPolicy: cdk.RemovalPolicy.RETAIN,
      lifecycleRules: [
        // Versioning keeps overwritten/deleted files; don't keep them forever.
        { noncurrentVersionExpiration: cdk.Duration.days(30) },
        { abortIncompleteMultipartUploadAfter: cdk.Duration.days(7) },
      ],
    });

    this.latestPrices = new dynamodb.Table(this, 'LatestPrices', {
      tableName: 'LatestPrices',
      partitionKey: { name: 'symbol', type: dynamodb.AttributeType.STRING },
      billingMode: dynamodb.BillingMode.PAY_PER_REQUEST,
      removalPolicy: cdk.RemovalPolicy.RETAIN,
    });

    this.deadLetter = new dynamodb.Table(this, 'TicksDeadLetter', {
      tableName: 'TicksDeadLetter',
      partitionKey: { name: 'source_partition', type: dynamodb.AttributeType.STRING },
      sortKey: { name: 'offset', type: dynamodb.AttributeType.NUMBER },
      billingMode: dynamodb.BillingMode.PAY_PER_REQUEST,
      timeToLiveAttribute: 'ttl',   // rejected records expire after 30 days (set by the consumer)
      removalPolicy: cdk.RemovalPolicy.RETAIN,
    });

    new cdk.CfnOutput(this, 'StreamBucketName', { value: this.bucket.bucketName });
  }
}
