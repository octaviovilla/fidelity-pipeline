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
 * Availability zones the cluster is placed in. MSK Serverless doesn't run
 * in every us-east-1 zone, and the default VPC has a subnet in all 6, so
 * passing every subnet risks a deploy failure on an unsupported zone.
 * 3 zones is enough redundancy at demo scale.
 *
 * Zone NAMES (us-east-1a...) map to different physical zones in each AWS
 * account. Before deploying, confirm these 3 map to supported zone IDs:
 *   aws ec2 describe-availability-zones --region us-east-1 \
 *     --query "AvailabilityZones[].[ZoneName,ZoneId]" --output table
 * and check the IDs against the MSK Serverless docs. Swap a name here if needed.
 */
export const KAFKA_AVAILABILITY_ZONES = ['us-east-1a', 'us-east-1b', 'us-east-1c'];

/**
 * Kafka infrastructure for the Kafka + EKS extension (PLAN_KAFKA_EKS.md).
 *
 * MSK Serverless, not a provisioned cluster: no broker sizing/patching to
 * manage, pay-per-use, and this is explicitly a demo-window build (stood up
 * to build/demo, then torn down -- see PLAN_KAFKA_EKS.md Phase 6/teardown).
 * A provisioned cluster's always-on broker cost would be the wrong shape for
 * that lifecycle.
 *
 * IAM auth only (no SASL/SCRAM, no plaintext/TLS-only access) -- matches the
 * rest of the repo's "no static credentials" posture (Secrets Manager +
 * task roles for everything else). Both the market-stream producer
 * (MarketStreamRole, Phase 2) and the EKS consumer's pod role (IRSA,
 * Phase 3) connect using their own IAM identity, not a shared secret.
 *
 * Topic creation: done here via the Kafka Admin API against the cluster's
 * IAM-auth endpoint, not CDK -- see the "Creating the topic" comment block
 * at the bottom of this file for the exact command, to run once after this
 * stack deploys. Note: aws-cdk-lib's AWS::MSK::Topic (CfnTopic) construct
 * does exist at this CDK version, but AWS's own MSK topic-management docs
 * describe it in the context of Provisioned clusters and it was not
 * confirmed against Serverless before this was written -- the admin-API
 * route below is the one verified to work regardless, so it's used here.
 * Worth revisiting CfnTopic as a simplification once that's confirmed.
 */
export class FidelityKafkaStack extends cdk.Stack {
  public readonly cluster: msk.CfnServerlessCluster;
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
      description: 'Shared by every client (producer, consumer) that connects to the fidelity-ticks MSK Serverless cluster',
      allowAllOutbound: true,
    });

    // This group is attached to the cluster's network interfaces, so it
    // controls who can reach the cluster. Clients connect on 9098 (IAM auth),
    // and that traffic must be allowed IN here. Two sources:
    //   - this group itself, so any client that also carries it can connect
    //     (the Phase 2 Fargate producer will). This matches AWS's own MSK
    //     Serverless client setup.
    //   - the EKS cluster's security group, added in FidelityEksStack, so
    //     pods on the EKS nodes can connect.
    this.clientSecurityGroup.addIngressRule(
      this.clientSecurityGroup,
      ec2.Port.tcp(KAFKA_IAM_PORT),
      'Kafka IAM-auth clients that carry this security group',
    );

    this.cluster = new msk.CfnServerlessCluster(this, 'TicksCluster', {
      clusterName: 'fidelity-ticks',
      vpcConfigs: [
        {
          // One subnet per zone in KAFKA_AVAILABILITY_ZONES. The default VPC
          // only has public subnets; MSK Serverless ENIs don't need outbound
          // internet, so that's fine for a demo-window cluster. A longer-lived
          // deployment should use private subnets with VPC endpoints.
          subnetIds: vpc.selectSubnets({
            subnetType: vpc.privateSubnets.length > 0
              ? ec2.SubnetType.PRIVATE_WITH_EGRESS
              : ec2.SubnetType.PUBLIC,
            availabilityZones: KAFKA_AVAILABILITY_ZONES,
            onePerAz: true,
          }).subnetIds,
          securityGroups: [this.clientSecurityGroup.securityGroupId],
        },
      ],
      clientAuthentication: {
        sasl: {
          iam: { enabled: true },
        },
      },
    });

    // Removal policy: this is a demo-window resource (PLAN_KAFKA_EKS.md
    // decisions, 2026-11-29) torn down deliberately with `cdk destroy` once
    // the Phase 4 evidence is captured -- not a long-lived stateful resource
    // like the DynamoDB tables or S3 lake bucket, which stay RETAIN. Default
    // (DESTROY-on-stack-deletion) is correct here and left unset.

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

/*
 * ---------------------------------------------------------------------------
 * Creating the market-ticks topic (run once, after this stack deploys)
 * ---------------------------------------------------------------------------
 * MSK Serverless has no CDK/CloudFormation construct for topics, so this is
 * a manual step using Kafka's own admin client against the IAM-auth
 * endpoint. From a machine with network access to the VPC (or via an SSM
 * session to something inside it -- MSK Serverless has no public endpoint):
 *
 *   # Bootstrap brokers (IAM-auth endpoint):
 *   aws kafka get-bootstrap-brokers --cluster-arn <ClusterArn output above>
 *
 *   # iam.properties (IAM-auth client config for kafka-topics.sh):
 *   security.protocol=SASL_SSL
 *   sasl.mechanism=AWS_MSK_IAM
 *   sasl.jaas.config=software.amazon.msk.auth.iam.IAMLoginModule required;
 *   sasl.client.callback.handler.class=software.amazon.msk.auth.iam.IAMClientCallbackHandler
 *
 *   kafka-topics.sh --bootstrap-server <endpoint from above> \
 *     --command-config iam.properties \
 *     --create --topic market-ticks --partitions 6 --replication-factor 2
 *
 *   # Verify:
 *   kafka-topics.sh --bootstrap-server <endpoint> --command-config iam.properties --list
 *
 * Replication factor 2 (not 3): MSK Serverless manages replication
 * internally and does not expose it as a configurable topic setting the way
 * a provisioned cluster does -- the --replication-factor flag is accepted by
 * the CLI but MSK Serverless applies its own internal durability settings.
 * Confirm current behavior against MSK Serverless docs before relying on
 * this if durability specifics matter for the demo.
 * ---------------------------------------------------------------------------
 */
