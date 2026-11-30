import * as path from 'node:path';
import * as cdk from 'aws-cdk-lib/core';
import * as athena from 'aws-cdk-lib/aws-athena';
import * as glue from 'aws-cdk-lib/aws-glue';
import * as iam from 'aws-cdk-lib/aws-iam';
import * as lambda from 'aws-cdk-lib/aws-lambda';
import * as logs from 'aws-cdk-lib/aws-logs';
import * as scheduler from 'aws-cdk-lib/aws-scheduler';
import { Construct } from 'constructs';

export const STREAM_DATABASE = 'fidelity_stream';
export const RAW_TICKS_TABLE = 'raw_ticks';
export const ICEBERG_TICKS_TABLE = 'market_ticks';
export const STREAM_WORKGROUP = 'fidelity-stream';

/**
 * Apache Iceberg table over the consumer's raw ticks (PLAN_KAFKA_EKS.md section 16).
 *
 *   s3://<stream bucket>/raw/ticks/dt=.../hour=.../   gzipped JSON from the EKS consumer
 *        │   Glue table fidelity_stream.raw_ticks (partition projection, no crawler)
 *        ▼   IcebergMerge Lambda, every 15 min in market hours: MERGE INTO (insert-only)
 *   s3://<stream bucket>/iceberg/market_ticks/         Iceberg, Parquet + zstd, day(ts)
 *            fidelity_stream.market_ticks  → Athena workgroup fidelity-stream
 *
 * Stays deployed and doesn't depend on Kafka or EKS: with no new raw files,
 * the merge is a cheap no-op. The Iceberg table itself is created by the
 * Lambda's first run with Athena SQL (CloudFormation can't declare Iceberg
 * partition transforms like day(ts)).
 *
 * Uses the stream bucket by name, not by construct reference, so the two
 * stacks don't lock each other with CloudFormation exports.
 */
export class FidelityStreamIcebergStack extends cdk.Stack {
  constructor(scope: Construct, id: string, props?: cdk.StackProps) {
    super(scope, id, props);

    const bucketName = `fidelity-ticks-stream-${this.account}-${this.region}`;
    const bucketArn = `arn:aws:s3:::${bucketName}`;
    const rawLocation = `s3://${bucketName}/raw/ticks/`;
    const icebergLocation = `s3://${bucketName}/iceberg/${ICEBERG_TICKS_TABLE}/`;

    // ------------------------------------------------------------------
    // Glue database and the raw JSON table
    // ------------------------------------------------------------------
    const db = new glue.CfnDatabase(this, 'StreamDatabase', {
      catalogId: this.account,
      databaseInput: {
        name: STREAM_DATABASE,
        description: 'Real-time tick feed from the Kafka consumer (raw JSON + Iceberg)',
      },
    });

    const rawTable = new glue.CfnTable(this, 'RawTicksTable', {
      catalogId: this.account,
      databaseName: STREAM_DATABASE,
      tableInput: {
        name: RAW_TICKS_TABLE,
        description: 'Validated ticks written by ticks-consumer every ~5 min (gzipped JSON Lines)',
        tableType: 'EXTERNAL_TABLE',
        parameters: {
          classification: 'json',
          compressionType: 'gzip',
          // Partition projection, like the lake tables: Athena works out the
          // dt/hour folders itself, so no crawler or MSCK REPAIR is needed.
          'projection.enabled': 'true',
          'projection.dt.type': 'date',
          'projection.dt.format': 'yyyy-MM-dd',
          'projection.dt.range': '2026-11-01,NOW',
          'projection.dt.interval': '1',
          'projection.dt.interval.unit': 'DAYS',
          'projection.hour.type': 'integer',
          'projection.hour.range': '0,23',
          'projection.hour.digits': '2',
          'storage.location.template': `${rawLocation}dt=\${dt}/hour=\${hour}/`,
        },
        partitionKeys: [
          { name: 'dt', type: 'string' },
          { name: 'hour', type: 'string' },
        ],
        storageDescriptor: {
          location: rawLocation,
          columns: [
            { name: 'symbol', type: 'string' },
            { name: 'ts_id', type: 'string' },
            { name: 'timestamp', type: 'string' },   // ISO 8601; converted to timestamp in the merge
            { name: 'price', type: 'double' },
            { name: 'size', type: 'double' },
            { name: 'exchange', type: 'string' },
            { name: 'conditions', type: 'array<string>' },
            { name: 'source', type: 'string' },      // "replay" for replayed rows
            { name: 'ingested_at', type: 'string' },
            { name: 'ttl', type: 'bigint' },
          ],
          inputFormat: 'org.apache.hadoop.mapred.TextInputFormat',
          outputFormat: 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat',
          serdeInfo: {
            serializationLibrary: 'org.openx.data.jsonserde.JsonSerDe',
            parameters: { 'ignore.malformed.json': 'true' },
          },
        },
      },
    });
    rawTable.addDependency(db);

    // ------------------------------------------------------------------
    // Athena workgroup: engine version 3 (MERGE INTO needs it), results in
    // the stream bucket, same 10 GB scan cap as the lake workgroup.
    // ------------------------------------------------------------------
    const workgroup = new athena.CfnWorkGroup(this, 'StreamWorkGroup', {
      name: STREAM_WORKGROUP,
      description: 'Queries over fidelity_stream (raw ticks and the Iceberg table)',
      recursiveDeleteOption: true,
      workGroupConfiguration: {
        enforceWorkGroupConfiguration: true,
        engineVersion: { selectedEngineVersion: 'Athena engine version 3' },
        bytesScannedCutoffPerQuery: 10 * 1024 * 1024 * 1024,
        resultConfiguration: { outputLocation: `s3://${bucketName}/athena-results/` },
      },
    });

    // ------------------------------------------------------------------
    // Merge Lambda
    // ------------------------------------------------------------------
    const logGroup = new logs.LogGroup(this, 'IcebergMergeLogGroup', {
      logGroupName: '/aws/lambda/IcebergMerge',
      retention: logs.RetentionDays.ONE_MONTH,
      removalPolicy: cdk.RemovalPolicy.RETAIN,
    });

    const role = new iam.Role(this, 'IcebergMergeRole', {
      roleName: 'IcebergMergeRole',
      description: 'Runs Athena MERGE/OPTIMIZE/VACUUM on fidelity_stream.market_ticks',
      assumedBy: new iam.ServicePrincipal('lambda.amazonaws.com'),
    });
    role.addToPolicy(new iam.PolicyStatement({
      sid: 'WriteOwnLogs',
      actions: ['logs:CreateLogStream', 'logs:PutLogEvents'],
      resources: [logGroup.logGroupArn, `${logGroup.logGroupArn}:*`],
    }));
    role.addToPolicy(new iam.PolicyStatement({
      sid: 'RunQueriesInStreamWorkgroup',
      actions: ['athena:StartQueryExecution', 'athena:GetQueryExecution', 'athena:GetQueryResults', 'athena:StopQueryExecution'],
      resources: [`arn:aws:athena:${this.region}:${this.account}:workgroup/${STREAM_WORKGROUP}`],
    }));
    role.addToPolicy(new iam.PolicyStatement({
      sid: 'StreamCatalog',
      actions: [
        'glue:GetDatabase', 'glue:GetTable', 'glue:GetTables', 'glue:CreateTable', 'glue:UpdateTable',
        'glue:GetPartitions', 'glue:BatchGetPartition',
      ],
      resources: [
        `arn:aws:glue:${this.region}:${this.account}:catalog`,
        `arn:aws:glue:${this.region}:${this.account}:database/${STREAM_DATABASE}`,
        `arn:aws:glue:${this.region}:${this.account}:table/${STREAM_DATABASE}/*`,
      ],
    }));
    role.addToPolicy(new iam.PolicyStatement({
      sid: 'ListStreamBucket',
      actions: ['s3:ListBucket', 's3:GetBucketLocation'],
      resources: [bucketArn],
    }));
    role.addToPolicy(new iam.PolicyStatement({
      sid: 'ReadRawTicks',
      actions: ['s3:GetObject'],
      resources: [`${bucketArn}/raw/ticks/*`],
    }));
    role.addToPolicy(new iam.PolicyStatement({
      sid: 'WriteIcebergAndResults',
      actions: ['s3:GetObject', 's3:PutObject', 's3:DeleteObject', 's3:AbortMultipartUpload'],
      resources: [`${bucketArn}/iceberg/*`, `${bucketArn}/athena-results/*`],
    }));
    // Only used if the stream bucket is ever registered with Lake Formation.
    role.addToPolicy(new iam.PolicyStatement({
      sid: 'LakeFormationDataAccess',
      actions: ['lakeformation:GetDataAccess'],
      resources: ['*'],
    }));

    const fn = new lambda.Function(this, 'IcebergMerge', {
      functionName: 'IcebergMerge',
      runtime: lambda.Runtime.PYTHON_3_15,
      architecture: lambda.Architecture.ARM_64,
      handler: 'lambda_function.handler',
      code: lambda.Code.fromAsset(path.join(__dirname, '../../src/iceberg_merge')),
      memorySize: 128,
      timeout: cdk.Duration.minutes(5),
      role,
      logGroup,
      environment: {
        WORKGROUP: STREAM_WORKGROUP,
        DATABASE: STREAM_DATABASE,
        RAW_TABLE: RAW_TICKS_TABLE,
        ICEBERG_TABLE: ICEBERG_TICKS_TABLE,
        ICEBERG_LOCATION: icebergLocation,
      },
    });
    fn.node.addDependency(rawTable);
    fn.node.addDependency(workgroup);

    // ------------------------------------------------------------------
    // Schedules (Pacific time, like the rest of the pipeline)
    // ------------------------------------------------------------------
    const schedulerRole = new iam.Role(this, 'IcebergMergeSchedulerRole', {
      roleName: 'IcebergMergeSchedulerRole',
      assumedBy: new iam.ServicePrincipal('scheduler.amazonaws.com', {
        conditions: { StringEquals: { 'aws:SourceAccount': this.account } },
      }),
    });
    fn.grantInvoke(schedulerRole);

    const schedule = (id: string, name: string, cron: string, input: object) =>
      new scheduler.CfnSchedule(this, id, {
        name,
        scheduleExpression: cron,
        scheduleExpressionTimezone: 'America/Los_Angeles',
        flexibleTimeWindow: { mode: 'OFF' },
        state: 'ENABLED',
        target: {
          arn: fn.functionArn,
          roleArn: schedulerRole.roleArn,
          input: JSON.stringify(input),
          retryPolicy: { maximumRetryAttempts: 1, maximumEventAgeInSeconds: 600 },
        },
      });

    // Every 15 minutes, 6:00 AM–1:45 PM PT on weekdays. The 1:45 run picks up
    // the last ticks after the 1:00 close (the consumer flushes every 5 min).
    schedule('MergeSchedule', 'IcebergMergeMarketHours', 'cron(0/15 6-13 ? * MON-FRI *)', { action: 'merge' });
    // Nightly: merge the day's small files, then expire old snapshots.
    schedule('MaintainSchedule', 'IcebergMaintainNightly', 'cron(0 2 * * ? *)', { action: 'maintain' });

    new cdk.CfnOutput(this, 'IcebergTable', { value: `${STREAM_DATABASE}.${ICEBERG_TICKS_TABLE}` });
  }
}
