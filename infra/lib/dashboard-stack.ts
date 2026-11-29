import * as cdk from 'aws-cdk-lib/core';
import * as iam from 'aws-cdk-lib/aws-iam';
import * as lakeformation from 'aws-cdk-lib/aws-lakeformation';
import * as quicksight from 'aws-cdk-lib/aws-quicksight';
import { Construct } from 'constructs';

type QsColumn = { name: string; type: string };

interface DashboardDatasetSpec {
  id: string;            // logical id suffix, e.g. 'DailyAccountValue'
  dataSetId: string;     // physical QuickSight DataSetId (must match the hand-created one, for import)
  name: string;
  viewName: string;      // Athena view name under fidelity_lake
  columns: QsColumn[];
  calculatedFields?: { name: string; expression: string }[];
}

const DATASETS: DashboardDatasetSpec[] = [
  {
    id: 'DailyAccountValue',
    dataSetId: 'fidelity-daily-account-value',
    name: 'Daily Account Value',
    viewName: 'v_daily_account_value',
    columns: [
      { name: 'dt', type: 'STRING' },
      { name: 'account_id', type: 'STRING' },
      { name: 'account_name', type: 'STRING' },
      { name: 'snapshot_time', type: 'STRING' },
      { name: 'market_value', type: 'DECIMAL' },
      { name: 'cost', type: 'DECIMAL' },
      { name: 'unrealized_pnl', type: 'DECIMAL' },
      { name: 'positions', type: 'INTEGER' },
    ],
    calculatedFields: [
      { name: 'Return Pct', expression: 'ifelse({cost} = 0, 0, {unrealized_pnl} / {cost})' },
    ],
  },
  {
    id: 'PositionPnl',
    dataSetId: 'fidelity-position-pnl',
    name: 'Position PnL',
    viewName: 'v_position_pnl',
    columns: [
      { name: 'dt', type: 'STRING' },
      { name: 'account_name', type: 'STRING' },
      { name: 'symbol', type: 'STRING' },
      { name: 'kind', type: 'STRING' },
      { name: 'units', type: 'DECIMAL' },
      { name: 'price', type: 'DECIMAL' },
      { name: 'cost_basis', type: 'DECIMAL' },
      { name: 'market_value', type: 'DECIMAL' },
      { name: 'unrealized_pnl', type: 'DECIMAL' },
      { name: 'pnl_pct', type: 'DECIMAL' },
    ],
    calculatedFields: [
      { name: 'Position Weight', expression: '{market_value} / sumOver({market_value}, [{dt}, {account_name}], PRE_AGG)' },
    ],
  },
  {
    id: 'DailyTicks',
    dataSetId: 'fidelity-daily-ticks',
    name: 'Daily Ticks',
    viewName: 'v_daily_ticks',
    columns: [
      { name: 'dt', type: 'STRING' },
      { name: 'symbol', type: 'STRING' },
      { name: 'open', type: 'DECIMAL' },
      { name: 'high', type: 'DECIMAL' },
      { name: 'low', type: 'DECIMAL' },
      { name: 'close', type: 'DECIMAL' },
      { name: 'volume', type: 'DECIMAL' },
      { name: 'trades', type: 'INTEGER' },
    ],
    calculatedFields: [
      { name: 'Daily Range Pct', expression: 'ifelse({close} = 0, 0, ({high} - {low}) / {close})' },
    ],
  },
  {
    id: 'PortfolioValueIntraday',
    dataSetId: 'fidelity-portfolio-value-intraday',
    name: 'Portfolio Value Intraday',
    viewName: 'v_portfolio_value_intraday',
    columns: [
      { name: 'dt', type: 'STRING' },
      { name: 'valued_at', type: 'STRING' },
      { name: 'total_value', type: 'DECIMAL' },
      { name: 'live_prices', type: 'INTEGER' },
      { name: 'fallback_prices', type: 'INTEGER' },
    ],
    calculatedFields: [
      { name: 'Fallback Rate', expression: 'ifelse({live_prices} + {fallback_prices} = 0, 0, {fallback_prices} / ({live_prices} + {fallback_prices}))' },
    ],
  },
];

const BASE_TABLES = ['holdings', 'market_ticks', 'portfolio_valuations'];

/**
 * QuickSight datasets + Lake Formation access + a minimal first-pass
 * analysis for the personal portfolio dashboard, built on top of
 * FidelityLakeStack's Athena views.
 *
 * IMPORTANT — this stack's 4 CfnDataSet resources and 9 LakeFormation
 * grants were originally created by hand / imported via `cdk import` on
 * 2026-11-28 (see PLAN.md). A normal `cdk deploy` on a clean account would
 * try to CREATE them and fail with "already exists" — import first using
 * infra/import/dashboard-mapping.json and infra/import/dashboard-grants-mapping.json.
 */
export class FidelityDashboardStack extends cdk.Stack {
  constructor(scope: Construct, id: string, props?: cdk.StackProps) {
    super(scope, id, props);

    const dataSourceArn = `arn:aws:quicksight:${this.region}:${this.account}:datasource/135da7b2-bcb8-461f-b7e2-8ef074955ac7`;
    const qsUserArn = `arn:aws:quicksight:${this.region}:${this.account}:user/default/exerciseuser`;

    // ---------------------------------------------------------------------
    // Lake Formation: grant the QuickSight USER arn (not the IAM service
    // role — confirmed 2026-11-28 that QuickSight's own LF integration
    // checks the quicksight:user/... principal type, never the assumed
    // IAM role seen in CloudTrail) DESCRIBE on both databases QuickSight's
    // queries touch, plus SELECT+DESCRIBE on the 4 views AND their 3
    // underlying base tables (views fail with "table does not exist" if
    // the base tables aren't separately granted).
    // ---------------------------------------------------------------------
    const grant = (
      lid: string,
      resource: lakeformation.CfnPrincipalPermissions.ResourceProperty,
      permissions: string[],
    ) => {
      const g = new lakeformation.CfnPrincipalPermissions(this, lid, {
        principal: { dataLakePrincipalIdentifier: qsUserArn },
        resource,
        permissions,
        permissionsWithGrantOption: [],
      });
      // `cdk import` sets DeletionPolicy: Retain automatically on every
      // imported grant, but without declaring it explicitly in code too,
      // the next `cdk diff` shows it as a removal. Both policies are
      // needed (CloudFormation Validate W3011) or an update-triggered
      // replacement could still delete the grant.
      g.cfnOptions.deletionPolicy = cdk.CfnDeletionPolicy.RETAIN;
      g.cfnOptions.updateReplacePolicy = cdk.CfnDeletionPolicy.RETAIN;
      return g;
    };

    // NOT managed here: a catalog-level DESCRIBE grant for the QuickSight
    // user ARN. This session tried `catalog: {}`, `catalog: null`,
    // `cdk.Lazy.any(() => ({}))`, and a raw `addPropertyOverride` with
    // `{ Id: this.account }` — every object-shaped value fails CDK's local
    // "CloudFormation Validate" check (F3012: "not of type 'string'",
    // seemingly a bug in that new, untyped-`any` check for this property),
    // and `null` passed synth but was rejected at live deploy ("'null'
    // values are not allowed in templates"). FidelityLakeStack's own
    // grant() helper never grants at the catalog level either — only
    // database/table/tableWildcard/dataLocation, all of which worked here
    // too. The catalog-level grant made by hand on 2026-11-28
    // (`arn:aws:quicksight:...:user/default/exerciseuser` → DESCRIBE on
    // the Data Catalog) is left in place in AWS, outside CDK, rather than
    // risk a deploy that revokes it while this CDK-expression bug is
    // unresolved.
    grant('QsLakeDbDescribe', { database: { catalogId: this.account, name: 'fidelity_lake' } }, ['DESCRIBE']);
    grant('QsDefaultDbDescribe', { database: { catalogId: this.account, name: 'default' } }, ['DESCRIBE']);

    for (const t of BASE_TABLES) {
      grant(`QsBaseTable_${t}`,
        { table: { catalogId: this.account, databaseName: 'fidelity_lake', name: t } },
        ['SELECT', 'DESCRIBE']);
    }
    for (const d of DATASETS) {
      grant(`QsView_${d.id}`,
        { table: { catalogId: this.account, databaseName: 'fidelity_lake', name: d.viewName } },
        ['SELECT', 'DESCRIBE']);
    }

    // ---------------------------------------------------------------------
    // QuickSight datasets (SPICE import from the 4 Athena views).
    // ---------------------------------------------------------------------
    const dataSetConstructs: Record<string, quicksight.CfnDataSet> = {};

    for (const d of DATASETS) {
      const physicalTableId = `${d.id}Table`;
      const allColumnNames = d.columns.map((c) => c.name);
      const calcFields = d.calculatedFields ?? [];

      const dataTransforms: quicksight.CfnDataSet.TransformOperationProperty[] = [];
      const projected = [...allColumnNames];
      for (const cf of calcFields) {
        dataTransforms.push({
          createColumnsOperation: {
            columns: [{
              columnName: cf.name,
              columnId: `${cf.name.replace(/\s+/g, '_').toLowerCase()}_calc`,
              expression: cf.expression,
            }],
          },
        });
        projected.push(cf.name);
      }
      dataTransforms.push({ projectOperation: { projectedColumns: projected } });

      const dataSet = new quicksight.CfnDataSet(this, `DataSet${d.id}`, {
        awsAccountId: this.account,
        dataSetId: d.dataSetId,
        name: d.name,
        importMode: 'SPICE',
        physicalTableMap: {
          [physicalTableId]: {
            relationalTable: {
              dataSourceArn,
              catalog: 'AwsDataCatalog',
              schema: 'fidelity_lake',
              name: d.viewName,
              inputColumns: d.columns.map((c) => ({ name: c.name, type: c.type })),
            },
          },
        },
        logicalTableMap: {
          LogicalTable1: {
            alias: d.name,
            source: { physicalTableId },
            dataTransforms,
          },
        },
        permissions: [{
          principal: qsUserArn,
          actions: [
            'quicksight:DescribeDataSet', 'quicksight:DescribeDataSetPermissions',
            'quicksight:PassDataSet', 'quicksight:DescribeIngestion', 'quicksight:ListIngestions',
            'quicksight:UpdateDataSet', 'quicksight:DeleteDataSet', 'quicksight:CreateIngestion',
            'quicksight:CancelIngestion', 'quicksight:UpdateDataSetPermissions',
          ],
        }],
      });

      // `cdk import` sets DeletionPolicy: Retain on these 4 datasets by
      // default (they hold real portfolio data). Declare both policies
      // explicitly — DeletionPolicy alone isn't enough (CDK's own synth
      // validator flags W3011: UpdateReplacePolicy is also needed, or an
      // update that forces replacement would still delete the old resource).
      dataSet.cfnOptions.deletionPolicy = cdk.CfnDeletionPolicy.RETAIN;
      dataSet.cfnOptions.updateReplacePolicy = cdk.CfnDeletionPolicy.RETAIN;

      dataSetConstructs[d.id] = dataSet;
    }

    // ---------------------------------------------------------------------
    // Full 3-sheet analysis: Portfolio Overview (KPIs + value trend +
    // positions), Positions (position-weight detail), Market (daily ticks).
    // Two live-only validation rules confirmed earlier today, applied here
    // proactively since cdk synth never catches either:
    //   1. A *DimensionField tied to a DATETIME-required field type
    //      (dateDimensionField) needs a real DATETIME column. Every date-ish
    //      column here (`dt`, `valued_at`) is STRING in the source views,
    //      so every date-ish field well below uses categoricalDimensionField.
    //   2. AWS::QuickSight::Analysis's valid permission set requires
    //      quicksight:RestoreAnalysis alongside the more obvious actions.
    // ---------------------------------------------------------------------
    const dailyAccountValueArn = `arn:aws:quicksight:${this.region}:${this.account}:dataset/fidelity-daily-account-value`;
    const dailyTicksArn = `arn:aws:quicksight:${this.region}:${this.account}:dataset/fidelity-daily-ticks`;
    const intradayArn = `arn:aws:quicksight:${this.region}:${this.account}:dataset/fidelity-portfolio-value-intraday`;
    const positionPnlArn = `arn:aws:quicksight:${this.region}:${this.account}:dataset/fidelity-position-pnl`;

    const analysisPermissionActions = [
      'quicksight:DescribeAnalysis', 'quicksight:DescribeAnalysisPermissions',
      'quicksight:UpdateAnalysis', 'quicksight:DeleteAnalysis',
      'quicksight:QueryAnalysis', 'quicksight:UpdateAnalysisPermissions',
      'quicksight:RestoreAnalysis',
    ];

    const analysis = new quicksight.CfnAnalysis(this, 'PortfolioAnalysis', {
      awsAccountId: this.account,
      analysisId: 'fidelity-portfolio-overview',
      name: 'Portfolio Overview',
      permissions: [{ principal: qsUserArn, actions: analysisPermissionActions }],
      definition: {
        dataSetIdentifierDeclarations: [
          { dataSetArn: dailyAccountValueArn, identifier: 'DailyAccountValue' },
          { dataSetArn: dailyTicksArn, identifier: 'DailyTicks' },
          { dataSetArn: intradayArn, identifier: 'PortfolioValueIntraday' },
          { dataSetArn: positionPnlArn, identifier: 'PositionPnl' },
        ],
        sheets: [{
          sheetId: 'overview',
          name: 'Portfolio Overview',
          visuals: [
            {
              kpiVisual: {
                visualId: 'kpi_total_value',
                title: { visibility: 'VISIBLE', formatText: { plainText: 'Total Value' } },
                chartConfiguration: {
                  fieldWells: {
                    values: [{ numericalMeasureField: { fieldId: 'kpi_total_value_measure', column: { dataSetIdentifier: 'PortfolioValueIntraday', columnName: 'total_value' }, aggregationFunction: { simpleNumericalAggregation: 'SUM' } } }],
                  },
                },
              },
            },
            {
              kpiVisual: {
                visualId: 'kpi_unrealized_pnl',
                title: { visibility: 'VISIBLE', formatText: { plainText: 'Unrealized P&L' } },
                chartConfiguration: {
                  fieldWells: {
                    values: [{ numericalMeasureField: { fieldId: 'kpi_unrealized_pnl_measure', column: { dataSetIdentifier: 'DailyAccountValue', columnName: 'unrealized_pnl' }, aggregationFunction: { simpleNumericalAggregation: 'SUM' } } }],
                  },
                },
              },
            },
            {
              kpiVisual: {
                visualId: 'kpi_return_pct',
                title: { visibility: 'VISIBLE', formatText: { plainText: 'Return %' } },
                chartConfiguration: {
                  fieldWells: {
                    values: [{ numericalMeasureField: { fieldId: 'kpi_return_pct_measure', column: { dataSetIdentifier: 'DailyAccountValue', columnName: 'Return Pct' }, aggregationFunction: { simpleNumericalAggregation: 'AVERAGE' } } }],
                  },
                },
              },
            },
            {
              lineChartVisual: {
                visualId: 'value_trend',
                title: { visibility: 'VISIBLE', formatText: { plainText: 'Portfolio value over time' } },
                chartConfiguration: {
                  fieldWells: {
                    lineChartAggregatedFieldWells: {
                      category: [{ categoricalDimensionField: { fieldId: 'valued_at_dim', column: { dataSetIdentifier: 'PortfolioValueIntraday', columnName: 'valued_at' } } }],
                      values: [{ numericalMeasureField: { fieldId: 'total_value_measure', column: { dataSetIdentifier: 'PortfolioValueIntraday', columnName: 'total_value' }, aggregationFunction: { simpleNumericalAggregation: 'SUM' } } }],
                    },
                  },
                },
              },
            },
          ],
        }, {
          sheetId: 'positions',
          name: 'Positions',
          visuals: [
            {
              tableVisual: {
                visualId: 'positions_table',
                title: { visibility: 'VISIBLE', formatText: { plainText: 'Positions by account and symbol' } },
                chartConfiguration: {
                  fieldWells: {
                    tableAggregatedFieldWells: {
                      groupBy: [
                        { categoricalDimensionField: { fieldId: 'account_name_dim', column: { dataSetIdentifier: 'PositionPnl', columnName: 'account_name' } } },
                        { categoricalDimensionField: { fieldId: 'symbol_dim', column: { dataSetIdentifier: 'PositionPnl', columnName: 'symbol' } } },
                      ],
                      values: [
                        { numericalMeasureField: { fieldId: 'units_measure', column: { dataSetIdentifier: 'PositionPnl', columnName: 'units' }, aggregationFunction: { simpleNumericalAggregation: 'SUM' } } },
                        { numericalMeasureField: { fieldId: 'market_value_measure', column: { dataSetIdentifier: 'PositionPnl', columnName: 'market_value' }, aggregationFunction: { simpleNumericalAggregation: 'SUM' } } },
                        { numericalMeasureField: { fieldId: 'unrealized_pnl_measure', column: { dataSetIdentifier: 'PositionPnl', columnName: 'unrealized_pnl' }, aggregationFunction: { simpleNumericalAggregation: 'SUM' } } },
                        { numericalMeasureField: { fieldId: 'position_weight_measure', column: { dataSetIdentifier: 'PositionPnl', columnName: 'Position Weight' }, aggregationFunction: { simpleNumericalAggregation: 'AVERAGE' } } },
                      ],
                    },
                  },
                },
              },
            },
          ],
        }, {
          sheetId: 'market',
          name: 'Market',
          visuals: [
            {
              lineChartVisual: {
                visualId: 'close_price_trend',
                title: { visibility: 'VISIBLE', formatText: { plainText: 'Close price by symbol' } },
                chartConfiguration: {
                  fieldWells: {
                    lineChartAggregatedFieldWells: {
                      category: [{ categoricalDimensionField: { fieldId: 'ticks_dt_dim', column: { dataSetIdentifier: 'DailyTicks', columnName: 'dt' } } }],
                      values: [{ numericalMeasureField: { fieldId: 'close_measure', column: { dataSetIdentifier: 'DailyTicks', columnName: 'close' }, aggregationFunction: { simpleNumericalAggregation: 'AVERAGE' } } }],
                      colors: [{ categoricalDimensionField: { fieldId: 'ticks_symbol_dim', column: { dataSetIdentifier: 'DailyTicks', columnName: 'symbol' } } }],
                    },
                  },
                },
              },
            },
            {
              tableVisual: {
                visualId: 'volatility_table',
                title: { visibility: 'VISIBLE', formatText: { plainText: 'Daily range by symbol' } },
                chartConfiguration: {
                  fieldWells: {
                    tableAggregatedFieldWells: {
                      groupBy: [
                        { categoricalDimensionField: { fieldId: 'ticks_symbol_table_dim', column: { dataSetIdentifier: 'DailyTicks', columnName: 'symbol' } } },
                      ],
                      values: [
                        { numericalMeasureField: { fieldId: 'daily_range_pct_measure', column: { dataSetIdentifier: 'DailyTicks', columnName: 'Daily Range Pct' }, aggregationFunction: { simpleNumericalAggregation: 'AVERAGE' } } },
                        { numericalMeasureField: { fieldId: 'volume_measure', column: { dataSetIdentifier: 'DailyTicks', columnName: 'volume' }, aggregationFunction: { simpleNumericalAggregation: 'SUM' } } },
                      ],
                    },
                  },
                },
              },
            },
          ],
        }],
      },
    });

    analysis.addDependency(dataSetConstructs['DailyAccountValue']);
    analysis.addDependency(dataSetConstructs['DailyTicks']);
    analysis.addDependency(dataSetConstructs['PortfolioValueIntraday']);
    analysis.addDependency(dataSetConstructs['PositionPnl']);
  }
}
