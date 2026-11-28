import * as cdk from 'aws-cdk-lib/core';
import { Construct } from 'constructs';
import { FidelityNetworkStack } from './network-stack';
import { FidelityDataStack } from './data-stack';
import { FidelityIngestStack } from './ingest-stack';
import { FidelityStreamStack } from './stream-stack';
import { FidelityLakeStack } from './lake-stack';
import { FidelityDashboardStack } from './dashboard-stack';

/**
 * The application stacks, grouped so CDK Pipelines can deploy them together.
 *
 * stackName is set explicitly so the pipeline updates the stacks that were
 * imported in Phase 2 (FidelityNetworkStack, FidelityDataStack,
 * FidelityIngestStack) instead of creating new "Prod-..." stacks.
 * Logical IDs are unchanged because they depend only on the path inside each stack.
 */
export class FidelityAppStage extends cdk.Stage {
  public readonly networkStack: FidelityNetworkStack;
  public readonly dataStack: FidelityDataStack;
  public readonly ingestStack: FidelityIngestStack;
  public readonly streamStack: FidelityStreamStack;
  public readonly lakeStack: FidelityLakeStack;
  public readonly dashboardStack: FidelityDashboardStack;

  constructor(scope: Construct, id: string, props?: cdk.StageProps) {
    super(scope, id, props);

    this.networkStack = new FidelityNetworkStack(this, 'FidelityNetworkStack', {
      stackName: 'FidelityNetworkStack',
    });
    this.dataStack = new FidelityDataStack(this, 'FidelityDataStack', {
      stackName: 'FidelityDataStack',
    });
    this.ingestStack = new FidelityIngestStack(this, 'FidelityIngestStack', {
      stackName: 'FidelityIngestStack',
    });
    this.streamStack = new FidelityStreamStack(this, 'FidelityStreamStack', {
      stackName: 'FidelityStreamStack',
    });
    this.lakeStack = new FidelityLakeStack(this, 'FidelityLakeStack', {
      stackName: 'FidelityLakeStack',
    });
    this.dashboardStack = new FidelityDashboardStack(this, 'FidelityDashboardStack', {
      stackName: 'FidelityDashboardStack',
    });
  }
}
