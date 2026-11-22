import * as path from 'node:path';
import * as cdk from 'aws-cdk-lib/core';
import * as athena from 'aws-cdk-lib/aws-athena';
import * as cloudwatch from 'aws-cdk-lib/aws-cloudwatch';
import * as glue from 'aws-cdk-lib/aws-glue';
import * as iam from 'aws-cdk-lib/aws-iam';
import * as lambda from 'aws-cdk-lib/aws-lambda';
import * as lakeformation from 'aws-cdk-lib/aws-lakeformation';
import * as logs from 'aws-cdk-lib/aws-logs';
import * as s3 from 'aws-cdk-lib/aws-s3';
import * as scheduler from 'aws-cdk-lib/aws-scheduler';
import { Construct } from 'constructs';

const SYMBOLS = [
  'ROL', 'AAPL', 'B', 'AU', 'GFI', 'JBS', 'NSRGY', 'RL', 'TSLA', 'TJX',
  'META', 'TLK', 'VZ', 'NYT', 'NVO', 'SNY', 'INTU', 'MSFT', 'ORCL', 'AMZN',
  'SMCI', 'IMO', 'SM', 'SPY', 'OXY', 'MPLX', 'WES', 'ATO', 'NRG', 'MU',
];

type Col = { name: string; type: string };

/**
 * Phase 5a: S3 data lake, daily export Lambda, Glue catalog, Athena workgroup.
 * Access is IAM-governed for now; Lake Formation permissions come in 5b.
 */
export class FidelityLakeStack extends cdk.Stack {
  public readonly bucket: s3.Bucket;

  constructor(scope: Construct, id: string, props?: cdk.StackProps) {
    super(scope, id, props);

    // ---------------------------------------------------------------- bucket
    this.bucket = new s3.Bucket(this, 'LakeBucket', {
      bucketName: `fidelity-lake-${this.account}-${this.region}`,
      encryption: s3.BucketEncryption.S3_MANAGED,
      blockPublicAccess: s3.BlockPublicAccess.BLOCK_ALL,
      enforceSSL: true,
      versioned: true,
      removalPolicy: cdk.RemovalPolicy.RETAIN,
      lifecycleRules: [
        { id: 'athena-results-30d', prefix: 'athena-results/', expiration: cdk.Duration.days(30) },
        { id: 'old-versions-30d', noncurrentVersionExpiration: cdk.Duration.days(30) },
      ],
    });
    const bucketName = this.bucket.bucketName;

    // ---------------------------------------------------------------- export Lambda
    const tableArn = (n: string) => `arn:aws:dynamodb:${this.region}:${this.account}:table/${n}`;

    const exportLogGroup = new logs.LogGroup(this, 'ExportLakeLogGroup', {
      logGroupName: '/aws/lambda/ExportLake',
      retention: logs.RetentionDays.THREE_MONTHS,
      removalPolicy: cdk.RemovalPolicy.RETAIN,
    });

    const exportRole = new iam.Role(this, 'ExportLakeRole', {
      roleName: 'ExportLakeRole',
      description: 'Least-privilege role for the ExportLake Lambda',
      assumedBy: new iam.ServicePrincipal('lambda.amazonaws.com'),
    });
    exportRole.addToPolicy(new iam.PolicyStatement({
      sid: 'ReadTables',
      actions: ['dynamodb:Query', 'dynamodb:Scan'],
      resources: ['FidelityHoldings', 'MarketTicksV2', 'PortfolioValuations'].map(tableArn),
    }));
    exportRole.addToPolicy(new iam.PolicyStatement({
      sid: 'WriteCurated',
      actions: ['s3:PutObject'],
      resources: [this.bucket.arnForObjects('curated/*')],
    }));
    exportRole.addToPolicy(new iam.PolicyStatement({
      sid: 'WriteOwnLogs',
      actions: ['logs:CreateLogStream', 'logs:PutLogEvents'],
      resources: [exportLogGroup.logGroupArn, `${exportLogGroup.logGroupArn}:*`],
    }));

    const exportFn = new lambda.Function(this, 'ExportLake', {
      functionName: 'ExportLake',
      runtime: lambda.Runtime.PYTHON_3_15,
      architecture: lambda.Architecture.ARM_64,
      handler: 'lambda_function.lambda_handler',
      code: lambda.Code.fromAsset(path.join(__dirname, '../../src/export_lake')),
      memorySize: 1024,
      timeout: cdk.Duration.minutes(15),
      environment: {
        LAKE_BUCKET: bucketName,
        HOLDINGS_TABLE: 'FidelityHoldings',
        TICKS_TABLE: 'MarketTicksV2',
        VALUATIONS_TABLE: 'PortfolioValuations',
        SYMBOLS: SYMBOLS.join(','),
      },
      role: exportRole,
      logGroup: exportLogGroup,
    });

    const exportSchedulerRole = new iam.Role(this, 'ExportLakeSchedulerRole', {
      roleName: 'ExportLakeSchedulerRole',
      assumedBy: new iam.ServicePrincipal('scheduler.amazonaws.com', {
        conditions: { StringEquals: { 'aws:SourceAccount': this.account } },
      }),
    });
    exportFn.grantInvoke(exportSchedulerRole);

    // 1:30 AM PT daily = after the previous UTC day has fully ended.
    new scheduler.CfnSchedule(this, 'ExportLakeDaily', {
      name: 'ExportLakeDaily',
      scheduleExpression: 'cron(30 1 * * ? *)',
      scheduleExpressionTimezone: 'America/Los_Angeles',
      flexibleTimeWindow: { mode: 'OFF' },
      state: 'ENABLED',
      target: {
        arn: exportFn.functionArn,
        roleArn: exportSchedulerRole.roleArn,
        retryPolicy: { maximumRetryAttempts: 2, maximumEventAgeInSeconds: 3600 },
      },
    });

    new cloudwatch.Alarm(this, 'ExportLakeErrors', {
      alarmName: 'ExportLake-errors',
      alarmDescription: 'The daily data lake export failed.',
      metric: exportFn.metricErrors({ period: cdk.Duration.hours(6), statistic: 'Sum' }),
      threshold: 1,
      evaluationPeriods: 1,
      comparisonOperator: cloudwatch.ComparisonOperator.GREATER_THAN_OR_EQUAL_TO_THRESHOLD,
      treatMissingData: cloudwatch.TreatMissingData.NOT_BREACHING,
    });

    // ---------------------------------------------------------------- Glue catalog
    const db = new glue.CfnDatabase(this, 'LakeDatabase', {
      catalogId: this.account,
      databaseInput: {
        name: 'fidelity_lake',
        description: 'Fidelity pipeline data lake (curated JSON, partitioned by dt)',
      },
    });

    const tables: Record<string, glue.CfnTable> = {};
    const addTable = (name: string, columns: Col[]) => {
      const location = `s3://${bucketName}/curated/${name}/`;
      const t = new glue.CfnTable(this, `Table_${name}`, {
        catalogId: this.account,
        databaseName: 'fidelity_lake',
        tableInput: {
          name,
          tableType: 'EXTERNAL_TABLE',
          parameters: {
            classification: 'json',
            compressionType: 'gzip',
            'projection.enabled': 'true',
            'projection.dt.type': 'date',
            'projection.dt.format': 'yyyy-MM-dd',
            'projection.dt.range': '2026-11-14,NOW',
            'projection.dt.interval': '1',
            'projection.dt.interval.unit': 'DAYS',
            'storage.location.template': `${location}dt=\${dt}/`,
          },
          partitionKeys: [{ name: 'dt', type: 'string' }],
          storageDescriptor: {
            location,
            columns,
            inputFormat: 'org.apache.hadoop.mapred.TextInputFormat',
            outputFormat: 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat',
            serdeInfo: {
              serializationLibrary: 'org.openx.data.jsonserde.JsonSerDe',
              parameters: { 'ignore.malformed.json': 'true' },
            },
          },
        },
      });
      t.addDependency(db);
      tables[name] = t;
    };

    addTable('holdings', [
      { name: 'snapshot_time', type: 'string' },
      { name: 'account_id', type: 'string' },
      { name: 'account_name', type: 'string' },
      { name: 'account_number', type: 'string' },
      { name: 'symbol', type: 'string' },
      { name: 'description', type: 'string' },
      { name: 'kind', type: 'string' },
      { name: 'units', type: 'double' },
      { name: 'price', type: 'double' },
      { name: 'cost_basis', type: 'double' },
      { name: 'market_value', type: 'double' },
    ]);
    addTable('market_ticks', [
      { name: 'symbol', type: 'string' },
      { name: 'ts_id', type: 'string' },
      { name: 'timestamp', type: 'string' },
      { name: 'price', type: 'double' },
      { name: 'size', type: 'double' },
      { name: 'exchange', type: 'string' },
      { name: 'conditions', type: 'array<string>' },
      { name: 'source', type: 'string' },
    ]);
    addTable('portfolio_valuations', [
      { name: 'valued_at', type: 'string' },
      { name: 'account_id', type: 'string' },
      { name: 'account_name', type: 'string' },
      { name: 'account_number', type: 'string' },
      { name: 'total_value', type: 'double' },
      { name: 'symbol', type: 'string' },
      { name: 'units', type: 'double' },
      { name: 'price', type: 'double' },
      { name: 'source', type: 'string' },
      { name: 'value', type: 'double' },
      { name: 'pnl', type: 'double' },
      { name: 'tick_age_min', type: 'double' },
    ]);

    // ---------------------------------------------------------------- Athena
    new athena.CfnWorkGroup(this, 'LakeWorkGroup', {
      name: 'fidelity',
      description: 'Queries over the fidelity_lake database',
      recursiveDeleteOption: true,
      workGroupConfiguration: {
        enforceWorkGroupConfiguration: true,
        publishCloudWatchMetricsEnabled: true,
        bytesScannedCutoffPerQuery: 10 * 1024 * 1024 * 1024,
        resultConfiguration: {
          outputLocation: `s3://${bucketName}/athena-results/`,
          encryptionConfiguration: { encryptionOption: 'SSE_S3' },
        },
      },
    });

    // ================================================================
    // Phase 5b: Lake Formation.
    //
    // Step 1 (LF_ENFORCED = false): admins, registered location, explicit
    // grants and a FidelityLakeReader role. The IAM_ALLOWED_PRINCIPALS grant
    // is left in place, so IAM access keeps working and nobody loses access.
    // Step 2 (LF_ENFORCED = true): remove IAM_ALLOWED_PRINCIPALS from the
    // tables (a manual command in docs/phase5b-runbook.md), then Lake
    // Formation alone decides who can read what.
    // ================================================================
    const adminArns = [
      `arn:aws:iam::${this.account}:user/exerciseuser`,
      `arn:aws:iam::${this.account}:role/cdk-hnb659fds-cfn-exec-role-${this.account}-${this.region}`,
    ];

    const lfSettings = new lakeformation.CfnDataLakeSettings(this, 'LakeFormationSettings', {
      admins: adminArns.map((a) => ({ dataLakePrincipalIdentifier: a })),
      // Keep today's behaviour for anything created later outside this stack.
      createDatabaseDefaultPermissions: [
        { principal: { dataLakePrincipalIdentifier: 'IAM_ALLOWED_PRINCIPALS' }, permissions: ['ALL'] },
      ],
      createTableDefaultPermissions: [
        { principal: { dataLakePrincipalIdentifier: 'IAM_ALLOWED_PRINCIPALS' }, permissions: ['ALL'] },
      ],
    });

    // Lake Formation reads S3 through this role, not the caller's IAM permissions.
    const lfDataAccessRole = new iam.Role(this, 'LakeFormationDataAccessRole', {
      roleName: 'FidelityLakeFormationDataAccess',
      description: 'Lake Formation access to the fidelity lake bucket only',
      assumedBy: new iam.ServicePrincipal('lakeformation.amazonaws.com', {
        conditions: { StringEquals: { 'aws:SourceAccount': this.account } },
      }),
    });
    this.bucket.grantRead(lfDataAccessRole, 'curated/*');

    const lfLocation = new lakeformation.CfnResource(this, 'LakeLocation', {
      resourceArn: this.bucket.arnForObjects('curated'),
      roleArn: lfDataAccessRole.roleArn,
      useServiceLinkedRole: false,
      hybridAccessEnabled: false,
    });
    lfLocation.node.addDependency(lfSettings);

    // Read-only analyst role: every column except account_number.
    const reader = new iam.Role(this, 'FidelityLakeReader', {
      roleName: 'FidelityLakeReader',
      description: 'Read-only access to fidelity_lake (account_number hidden)',
      assumedBy: new iam.AccountRootPrincipal(),
    });
    reader.addToPolicy(new iam.PolicyStatement({
      sid: 'AthenaAndCatalog',
      actions: [
        'athena:StartQueryExecution', 'athena:GetQueryExecution', 'athena:GetQueryResults',
        'athena:StopQueryExecution', 'athena:GetWorkGroup',
        'glue:GetDatabase', 'glue:GetDatabases', 'glue:GetTable', 'glue:GetTables',
        'glue:GetPartition', 'glue:GetPartitions',
        'lakeformation:GetDataAccess',
      ],
      resources: ['*'],
    }));
    reader.addToPolicy(new iam.PolicyStatement({
      sid: 'AthenaResults',
      actions: ['s3:GetObject', 's3:PutObject', 's3:ListBucket', 's3:GetBucketLocation'],
      resources: [this.bucket.bucketArn, this.bucket.arnForObjects('athena-results/*')],
    }));

    const grant = (
      id: string,
      principalArn: string,
      resource: lakeformation.CfnPrincipalPermissions.ResourceProperty,
      permissions: string[],
      grantable: string[] = [],
    ) => {
      const g = new lakeformation.CfnPrincipalPermissions(this, id, {
        principal: { dataLakePrincipalIdentifier: principalArn },
        resource,
        permissions,
        permissionsWithGrantOption: grantable,
      });
      g.node.addDependency(lfSettings);
      g.node.addDependency(db);
      Object.values(tables).forEach((t) => g.node.addDependency(t));
      return g;
    };

    const owner = adminArns[0];
    grant('OwnerDatabase', owner,
      { database: { catalogId: this.account, name: 'fidelity_lake' } },
      ['ALL'], ['ALL']);
    grant('OwnerTables', owner,
      { table: { catalogId: this.account, databaseName: 'fidelity_lake', tableWildcard: {} } },
      ['ALL'], ['ALL']);

    grant('ReaderDatabase', reader.roleArn,
      { database: { catalogId: this.account, name: 'fidelity_lake' } },
      ['DESCRIBE']);
    for (const name of ['holdings', 'portfolio_valuations']) {
      grant(`Reader_${name}`, reader.roleArn,
        { tableWithColumns: {
          catalogId: this.account, databaseName: 'fidelity_lake', name,
          columnWildcard: { excludedColumnNames: ['account_number'] },
        } },
        ['SELECT']);
    }
    grant('Reader_market_ticks', reader.roleArn,
      { table: { catalogId: this.account, databaseName: 'fidelity_lake', name: 'market_ticks' } },
      ['SELECT', 'DESCRIBE']);

    grant('LocationOwner', owner,
      { dataLocation: { catalogId: this.account, resourceArn: this.bucket.arnForObjects('curated') } },
      ['DATA_LOCATION_ACCESS']).node.addDependency(lfLocation);

    new cdk.CfnOutput(this, 'ReaderRoleArn', { value: reader.roleArn });
  }
}
