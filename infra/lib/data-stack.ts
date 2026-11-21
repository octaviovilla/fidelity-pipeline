import * as cdk from 'aws-cdk-lib/core';
import * as dynamodb from 'aws-cdk-lib/aws-dynamodb';
import { Construct } from 'constructs';

export class FidelityDataStack extends cdk.Stack {
  public readonly holdingsTable: dynamodb.ITable;
  public readonly ticksTable: dynamodb.ITable;
  public readonly ticksV2Table: dynamodb.ITable;
  public readonly valuationsTable: dynamodb.ITable;

  constructor(scope: Construct, id: string, props?: cdk.StackProps) {
    super(scope, id, props);

    // -----------------------------------------------------------------------
    // FidelityHoldings
    // Live: PAY_PER_REQUEST, PK account_id (S), SK snapshot_time (S)
    //       PITR DISABLED, TTL DISABLED, encryption AWS_OWNED (default)
    //       DeletionProtection DISABLED (matches live; don't change here)
    // -----------------------------------------------------------------------
    const holdingsTable = new dynamodb.Table(this, 'FidelityHoldings', {
      tableName: 'FidelityHoldings',
      partitionKey: { name: 'account_id',    type: dynamodb.AttributeType.STRING },
      sortKey:      { name: 'snapshot_time', type: dynamodb.AttributeType.STRING },
      billingMode: dynamodb.BillingMode.PAY_PER_REQUEST,
      removalPolicy: cdk.RemovalPolicy.RETAIN,
      // PITR is DISABLED live — don't enable it here; match exactly.
      pointInTimeRecoverySpecification: { pointInTimeRecoveryEnabled: false },
      // TTL is DISABLED live — omit ttlAttribute.
      // Encryption: live uses AWS_OWNED (the default); no need to set it.
      deletionProtection: false,
    });

    this.holdingsTable = holdingsTable;

    // -----------------------------------------------------------------------
    // MarketTicks
    // Live: PAY_PER_REQUEST, PK symbol (S), SK timestamp (S)
    //       PITR DISABLED, TTL DISABLED, DeletionProtection DISABLED
    // -----------------------------------------------------------------------
    const ticksTable = new dynamodb.Table(this, 'MarketTicks', {
      tableName: 'MarketTicks',
      partitionKey: { name: 'symbol',    type: dynamodb.AttributeType.STRING },
      sortKey:      { name: 'timestamp', type: dynamodb.AttributeType.STRING },
      billingMode: dynamodb.BillingMode.PAY_PER_REQUEST,
      removalPolicy: cdk.RemovalPolicy.RETAIN,
      pointInTimeRecoverySpecification: { pointInTimeRecoveryEnabled: false },
      deletionProtection: false,
    });

    this.ticksTable = ticksTable;

    // -----------------------------------------------------------------------
    // MarketTicksV2 (§17.5): one item per trade.
    // SK ts_id = "<ISO timestamp>#<trade id>" so trades in the same
    // microsecond no longer overwrite each other. ttl = epoch seconds
    // (now + 90 days) set by the writer.
    // -----------------------------------------------------------------------
    const ticksV2Table = new dynamodb.Table(this, 'MarketTicksV2', {
      tableName: 'MarketTicksV2',
      partitionKey: { name: 'symbol', type: dynamodb.AttributeType.STRING },
      sortKey:      { name: 'ts_id',  type: dynamodb.AttributeType.STRING },
      billingMode: dynamodb.BillingMode.PAY_PER_REQUEST,
      timeToLiveAttribute: 'ttl',
      pointInTimeRecoverySpecification: { pointInTimeRecoveryEnabled: true },
      deletionProtection: true,
      removalPolicy: cdk.RemovalPolicy.RETAIN,
    });

    this.ticksV2Table = ticksV2Table;

    // PortfolioValuations (§17.6): written by the ValuePortfolio Lambda.
    // One item per account per run; PK account_id, SK valued_at (ISO UTC).
    const valuationsTable = new dynamodb.Table(this, 'PortfolioValuations', {
      tableName: 'PortfolioValuations',
      partitionKey: { name: 'account_id', type: dynamodb.AttributeType.STRING },
      sortKey:      { name: 'valued_at',  type: dynamodb.AttributeType.STRING },
      billingMode: dynamodb.BillingMode.PAY_PER_REQUEST,
      pointInTimeRecoverySpecification: { pointInTimeRecoveryEnabled: true },
      deletionProtection: true,
      removalPolicy: cdk.RemovalPolicy.RETAIN,
    });

    this.valuationsTable = valuationsTable;
  }
}
