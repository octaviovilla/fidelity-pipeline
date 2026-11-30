import * as cdk from 'aws-cdk-lib/core';
import { Construct } from 'constructs';
import { FidelityNetworkStack } from './network-stack';
import { FidelityDataStack } from './data-stack';
import { FidelityIngestStack } from './ingest-stack';
import { FidelityStreamStack } from './stream-stack';
import { FidelityLakeStack } from './lake-stack';
import { FidelityDashboardStack } from './dashboard-stack';
import { FidelityKafkaStack } from './kafka-stack';
import { FidelityEksStack } from './eks-stack';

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
  public readonly kafkaStack: FidelityKafkaStack;
  public readonly eksStack: FidelityEksStack;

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
    // Kafka + EKS extension (PLAN_KAFKA_EKS.md), single-sitting demo only.
    // Merging this to main makes CodePipeline create both clusters, and
    // together they bill ~$0.88/hour (~$21/day) from that moment, mostly
    // MSK Serverless's hourly cluster fee. Tear down the same day:
    // remove both stacks from this file and merge, then
    // `aws cloudformation delete-stack` EKS first, then Kafka (PLAN §7 Phase 6).
    this.kafkaStack = new FidelityKafkaStack(this, 'FidelityKafkaStack', {
      stackName: 'FidelityKafkaStack',
    });
    // Depends on the Kafka stack (security group rule, IAM statements), so it
    // must be deleted before Kafka.
    this.eksStack = new FidelityEksStack(this, 'FidelityEksStack', {
      stackName: 'FidelityEksStack',
      kafka: this.kafkaStack,
    });
  }
}
