import * as cdk from 'aws-cdk-lib/core';
import * as dynamodb from 'aws-cdk-lib/aws-dynamodb';
import { Construct } from 'constructs';

export class FidelityDataStack extends cdk.Stack {
  public readonly holdingsTable: dynamodb.ITable;
  public readonly ticksTable: dynamodb.ITable;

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
  }
}
