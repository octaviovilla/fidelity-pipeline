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
import { FidelityStreamStorageStack } from './stream-storage-stack';
import { FidelityStreamIcebergStack } from './stream-iceberg-stack';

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
  public readonly streamStorageStack: FidelityStreamStorageStack;
  public readonly streamIcebergStack: FidelityStreamIcebergStack;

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
    // Kafka + EKS extension (PLAN_KAFKA_EKS.md). MSK Provisioned (3 x
    // kafka.t3.small) since 2026-11-29; bills by the hour until deleted.
    // To remove: first turn Phase 2 off (below), then delete EKS, then Kafka
    // (PLAN section 7, Phase 6).
    this.kafkaStack = new FidelityKafkaStack(this, 'FidelityKafkaStack', {
      stackName: 'FidelityKafkaStack',
    });

    // Phase 2: the live stream also publishes to market-ticks, but only when
    // the cluster's IAM bootstrap string is set in cdk.json context as
    // `mskBootstrapServers`. While it's empty, FidelityStreamStack has no
    // reference to the Kafka stack at all, so the always-on stream never
    // depends on demo infrastructure by accident. To turn Phase 2 off, empty
    // it and merge BEFORE deleting the Kafka stack (otherwise CloudFormation
    // refuses to delete exports the stream stack is still using).
    const mskBootstrapServers = String(this.node.tryGetContext('mskBootstrapServers') ?? '').trim();
    this.streamStack = new FidelityStreamStack(this, 'FidelityStreamStack', {
      stackName: 'FidelityStreamStack',
      ...(mskBootstrapServers ? { kafka: this.kafkaStack, mskBootstrapServers } : {}),
    });
    this.lakeStack = new FidelityLakeStack(this, 'FidelityLakeStack', {
      stackName: 'FidelityLakeStack',
    });
    this.dashboardStack = new FidelityDashboardStack(this, 'FidelityDashboardStack', {
      stackName: 'FidelityDashboardStack',
    });
    // Bucket and tables the Kafka consumer writes to. Retained and kept
    // deployed when the Kafka and EKS stacks are torn down; nothing in it
    // bills by the hour.
    this.streamStorageStack = new FidelityStreamStorageStack(this, 'FidelityStreamStorageStack', {
      stackName: 'FidelityStreamStorageStack',
    });
    // Iceberg table over the consumer's raw ticks. Stays deployed; doesn't
    // depend on Kafka or EKS. Deploys after the storage stack (needs the bucket).
    this.streamIcebergStack = new FidelityStreamIcebergStack(this, 'FidelityStreamIcebergStack', {
      stackName: 'FidelityStreamIcebergStack',
    });
    this.streamIcebergStack.addDependency(this.streamStorageStack);
    // Depends on the Kafka stack (security group rule, IAM statements), so it
    // must be deleted before Kafka.
    this.eksStack = new FidelityEksStack(this, 'FidelityEksStack', {
      stackName: 'FidelityEksStack',
      kafka: this.kafkaStack,
    });
  }
}
