import * as cdk from 'aws-cdk-lib/core';
import * as ec2 from 'aws-cdk-lib/aws-ec2';
import * as msk from 'aws-cdk-lib/aws-msk';
import * as iam from 'aws-cdk-lib/aws-iam';
import { Construct } from 'constructs';

/**
 * Number of partitions on the market-ticks topic. 6 is enough to show
 * partition assignment spreading across a 2-3 pod consumer group (Phase 4)
 * without being excessive for a demo-scale topic. Keyed by `symbol`
 * (see src/market_stream/kafka_publisher.py), so a given symbol's ticks
 * always land on the same partition/consumer.
 */
export const MARKET_TICKS_PARTITIONS = 6;
export const MARKET_TICKS_TOPIC_NAME = 'market-ticks';
export const TICKS_CONSUMER_GROUP_NAME = 'ticks-processor';

/** Port MSK uses for IAM-auth clients. */
export const KAFKA_IAM_PORT = 9098;

/**
 * Availability zones the cluster is placed in, one broker per zone. MSK
 * needs the broker count to be a multiple of the zone count, so 3 zones
 * means 3 brokers, which is what allows 3 copies of each partition.
 *
 * In this account these are zone IDs use1-az6, use1-az1 and use1-az2
 * (checked 2026-11-29); us-east-1e (use1-az3) is avoided. Zone names map to
 * different physical zones in each AWS account.
 */
export const KAFKA_AVAILABILITY_ZONES = ['us-east-1a', 'us-east-1b', 'us-east-1c'];

/**
 * Brokers. kafka.t3.small is MSK's smallest and cheapest size. It supports
 * IAM auth but accepts only about 1 new connection per broker per second
 * (AWS re:Post), so clients that reconnect rapidly can be refused. Fine at
 * this pipeline's volume. Check the hourly rate on aws.amazon.com/msk/pricing.
 */
export const KAFKA_BROKER_INSTANCE_TYPE = 'kafka.t3.small';
export const KAFKA_BROKER_COUNT = KAFKA_AVAILABILITY_ZONES.length;
export const KAFKA_BROKER_STORAGE_GB = 10;
/** 3.9.x is the version AWS marks as recommended (supported-kafka-versions page, checked 2026-11-29). */
export const KAFKA_VERSION = '3.9.x';

/**
 * Kafka infrastructure for the Kafka + EKS extension (PLAN_KAFKA_EKS.md).
 *
 * MSK Provisioned with 3 x kafka.t3.small (switched from MSK Serverless on
 * 2026-11-29). Serverless charges $0.75 per cluster-hour whether or not
 * data flows (~$540/month); three t3.small brokers cost far less per hour.
 * Neither can be paused, so this is still a demo-only cluster that's torn
 * down after use (PLAN_KAFKA_EKS.md Phase 6).
 *
 * IAM auth only (no SASL/SCRAM, no plaintext/TLS-only access) -- matches the
 * rest of the repo's "no static credentials" posture (Secrets Manager +
 * task roles for everything else). Both the market-stream producer
 * (MarketStreamRole, Phase 2) and the EKS pods (Pod Identity, Phase 3)
 * connect using their own IAM identity, not a shared secret.
 *
 * Topic creation: still done by the create-topic Kubernetes Job, which is
 * proven to work. Provisioned clusters on Kafka 3.6+ also support MSK's
 * topic APIs and the CfnTopic CloudFormation resource, so the topic could
 * move into this stack later.
 */
export class FidelityKafkaStack extends cdk.Stack {
  public readonly cluster: msk.CfnCluster;
  public readonly clientSecurityGroup: ec2.SecurityGroup;

  /** Attach to any role that only needs to publish to market-ticks (e.g. MarketStreamRole, Phase 2). */
  public readonly producerPolicyStatement: iam.PolicyStatement;

  /** Attach to any role that reads market-ticks as part of consumer group `ticks-processor` (e.g. the EKS consumer's IRSA role, Phase 3). */
  public readonly consumerPolicyStatement: iam.PolicyStatement;

  /** Attach to a role that creates the market-ticks topic (the create-topic Job's pod role, Phase 3). */
  public readonly adminPolicyStatement: iam.PolicyStatement;

  /** Attach to a read-only role that reports ticks-processor's partition assignment and lag (the lag-check Job, Phase 4). */
  public readonly monitorPolicyStatement: iam.PolicyStatement;

  constructor(scope: Construct, id: string, props?: cdk.StackProps) {
    super(scope, id, props);

    const vpc = ec2.Vpc.fromLookup(this, 'DefaultVpc', { isDefault: true });

    // Security group shared by every client that needs to reach the
    // cluster: the market-stream Fargate task (Phase 2) and the EKS
    // consumer's pods (Phase 3). Both stacks import this group by its
    // exported ID rather than this stack reaching into theirs, so
    // FidelityKafkaStack has no dependency on either.
    this.clientSecurityGroup = new ec2.SecurityGroup(this, 'KafkaClientSg', {
      vpc,
      securityGroupName: 'fidelity-kafka-clients',
      description: 'Kafka brokers and every client (producer, consumer) that connects to the fidelity-ticks MSK cluster',
      allowAllOutbound: true,
    });

    // This group is attached to the brokers, so it controls who can reach
    // them. Clients connect on 9098 (IAM auth), and that traffic must be
    // allowed IN here. Two sources:
    //   - this group itself, so any client that also carries it can connect
    //     (the Phase 2 Fargate producer will).
    //   - the EKS cluster's security group, added in FidelityEksStack, so
    //     pods on the EKS nodes can connect.
    this.clientSecurityGroup.addIngressRule(
      this.clientSecurityGroup,
      ec2.Port.tcp(KAFKA_IAM_PORT),
      'Kafka IAM-auth clients that carry this security group',
    );

    // One broker per zone. The default VPC only has public subnets; brokers
    // get no public access (MSK's default), so they're reachable only
    // inside the VPC.
    const subnetIds = vpc.selectSubnets({
      subnetType: vpc.privateSubnets.length > 0
        ? ec2.SubnetType.PRIVATE_WITH_EGRESS
        : ec2.SubnetType.PUBLIC,
      availabilityZones: KAFKA_AVAILABILITY_ZONES,
      onePerAz: true,
    }).subnetIds;

    this.cluster = new msk.CfnCluster(this, 'TicksCluster', {
      clusterName: 'fidelity-ticks',
      kafkaVersion: KAFKA_VERSION,
      numberOfBrokerNodes: KAFKA_BROKER_COUNT,
      brokerNodeGroupInfo: {
        instanceType: KAFKA_BROKER_INSTANCE_TYPE,
        clientSubnets: subnetIds,
        securityGroups: [this.clientSecurityGroup.securityGroupId],
        storageInfo: { ebsStorageInfo: { volumeSize: KAFKA_BROKER_STORAGE_GB } },
      },
      clientAuthentication: {
        sasl: {
          iam: { enabled: true },
        },
        unauthenticated: { enabled: false },
      },
      encryptionInfo: {
        encryptionInTransit: { clientBroker: 'TLS', inCluster: true },
      },
    });

    // Removal policy: demo-only, torn down after each run (PLAN_KAFKA_EKS.md
    // Phase 6), so it is deliberately not retained, unlike the DynamoDB
    // tables and the S3 lake. The topic's data is lost on teardown; the lake
    // holds the source data.

    new cdk.CfnOutput(this, 'ClusterArn', {
      value: this.cluster.attrArn,
      exportName: 'FidelityKafkaStack-ClusterArn',
    });

    // ------------------------------------------------------------------
    // IAM: reusable policy statements granting the actions needed to
    // produce or consume the market-ticks topic. Attach these to any role
    // that needs Kafka access (MarketStreamRole in Phase 2, the EKS
    // consumer's IRSA role in Phase 3) rather than duplicating the
    // resource ARN pattern in every stack.
    //
    // Scoped to this one cluster/topic/group, not every MSK resource in
    // the account. Consumer-group actions (AlterGroup/DescribeGroup) are
    // separate from topic actions because consumer groups are a distinct
    // resource type under Kafka's ACL model -- a role that only produces
    // (the market stream) does not need them.
    //
    // ARN shape (MSK IAM access control): the resource type replaces
    // `cluster`, and the cluster name and UUID follow it:
    //   arn:aws:kafka:<region>:<account>:cluster/fidelity-ticks/<uuid>
    //   arn:aws:kafka:<region>:<account>:topic/fidelity-ticks/<uuid>/market-ticks
    //   arn:aws:kafka:<region>:<account>:group/fidelity-ticks/<uuid>/ticks-processor
    // (An earlier version appended /topic/... to the cluster ARN. That matches
    // nothing, and the consumer failed with GroupAuthorizationFailedError.)
    // The UUID is only known at deploy time, so take it from the cluster ARN.
    // Provisioned cluster ARNs have the same cluster/<name>/<uuid> shape as
    // Serverless ones, so this works for both.
    // ------------------------------------------------------------------
    const clusterUuid = cdk.Fn.select(2, cdk.Fn.split('/', this.cluster.attrArn));
    const arnPrefix = `arn:${this.partition}:kafka:${this.region}:${this.account}`;
    const topicArn = `${arnPrefix}:topic/fidelity-ticks/${clusterUuid}/${MARKET_TICKS_TOPIC_NAME}`;
    const groupArn = `${arnPrefix}:group/fidelity-ticks/${clusterUuid}/${TICKS_CONSUMER_GROUP_NAME}`;

    this.producerPolicyStatement = new iam.PolicyStatement({
      sid: 'KafkaProduceMarketTicks',
      actions: ['kafka-cluster:Connect', 'kafka-cluster:WriteData', 'kafka-cluster:DescribeTopic'],
      resources: [this.cluster.attrArn, topicArn],
    });

    this.consumerPolicyStatement = new iam.PolicyStatement({
      sid: 'KafkaConsumeMarketTicks',
      actions: [
        'kafka-cluster:Connect',
        'kafka-cluster:ReadData',
        'kafka-cluster:DescribeTopic',
        'kafka-cluster:AlterGroup',
        'kafka-cluster:DescribeGroup',
      ],
      resources: [this.cluster.attrArn, topicArn, groupArn],
    });

    // Creating a topic needs CreateTopic on the topic's ARN. Only the
    // one-off create-topic Job gets this; no long-running workload does.
    this.adminPolicyStatement = new iam.PolicyStatement({
      sid: 'KafkaCreateMarketTicksTopic',
      actions: ['kafka-cluster:Connect', 'kafka-cluster:CreateTopic', 'kafka-cluster:DescribeTopic'],
      resources: [this.cluster.attrArn, topicArn],
    });

    // Read-only: look up end offsets (DescribeTopic), and the group's members
    // and committed offsets (DescribeGroup). It can't read messages, write,
    // or join the group.
    this.monitorPolicyStatement = new iam.PolicyStatement({
      sid: 'KafkaDescribeTicksLag',
      actions: ['kafka-cluster:Connect', 'kafka-cluster:DescribeTopic', 'kafka-cluster:DescribeGroup'],
      resources: [this.cluster.attrArn, topicArn, groupArn],
    });
  }
}
