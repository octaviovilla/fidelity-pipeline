import * as cdk from 'aws-cdk-lib/core';
import * as ec2 from 'aws-cdk-lib/aws-ec2';
import * as ecr from 'aws-cdk-lib/aws-ecr';
import * as eks from 'aws-cdk-lib/aws-eks';
import * as iam from 'aws-cdk-lib/aws-iam';
import { Construct } from 'constructs';
import { FidelityKafkaStack, KAFKA_AVAILABILITY_ZONES, KAFKA_IAM_PORT } from './kafka-stack';

/**
 * Kubernetes version. 1.37 was the newest EKS version in standard support as
 * of late Oct 2026 (third-party calendar, not AWS). Confirm before deploying:
 *   aws eks describe-cluster-versions --region us-east-1 \
 *     --query "clusterVersions[?versionStatus=='STANDARD_SUPPORT'].clusterVersion"
 */
export const EKS_VERSION = '1.37';

/** Namespace and service account names the k8s/ manifests must use. */
export const K8S_NAMESPACE = 'fidelity';
export const CONSUMER_SERVICE_ACCOUNT = 'ticks-consumer';
export const REPLAY_SERVICE_ACCOUNT = 'ticks-replay';
export const KAFKA_ADMIN_SERVICE_ACCOUNT = 'kafka-admin';
export const LAG_CHECK_SERVICE_ACCOUNT = 'lag-check';

export interface FidelityEksStackProps extends cdk.StackProps {
  /** Supplies the Kafka security group and the producer/consumer/admin IAM statements. */
  readonly kafka: FidelityKafkaStack;
}

/**
 * EKS cluster for the Kafka consumer (PLAN_KAFKA_EKS.md Phase 3).
 *
 * Built from L1 (Cfn*) constructs rather than the L2 eks.Cluster. The L2
 * needs a separate kubectl Lambda layer package and runs kubectl inside a
 * Lambda for every manifest; here the cluster is plain infrastructure and
 * the workload is applied with `kubectl apply -k k8s/` (decided Q2).
 *
 * Pods get AWS permissions through EKS Pod Identity, not IRSA. Same result
 * (each Kubernetes service account maps to its own IAM role), but no OIDC
 * provider to manage. boto3 and the MSK IAM signer both pick the
 * credentials up automatically.
 *
 * Demo-window resource: torn down after the Phase 4 evidence is captured
 * (PLAN_KAFKA_EKS.md Phase 6), so nothing here is retained.
 */
export class FidelityEksStack extends cdk.Stack {
  public readonly cluster: eks.CfnCluster;

  constructor(scope: Construct, id: string, props: FidelityEksStackProps) {
    super(scope, id, props);
    const { kafka } = props;

    const vpc = ec2.Vpc.fromLookup(this, 'DefaultVpc', { isDefault: true });
    // Same 3 zones as the Kafka cluster, so pod-to-broker traffic can stay in-zone.
    // The default VPC only has public subnets; nodes get public IPs to pull images.
    const subnetIds = vpc.selectSubnets({
      subnetType: ec2.SubnetType.PUBLIC,
      availabilityZones: KAFKA_AVAILABILITY_ZONES,
      onePerAz: true,
    }).subnetIds;

    // ------------------------------------------------------------------
    // Control plane
    // ------------------------------------------------------------------
    const clusterRole = new iam.Role(this, 'EksClusterRole', {
      roleName: 'FidelityEksClusterRole',
      assumedBy: new iam.ServicePrincipal('eks.amazonaws.com'),
      managedPolicies: [iam.ManagedPolicy.fromAwsManagedPolicyName('AmazonEKSClusterPolicy')],
    });

    this.cluster = new eks.CfnCluster(this, 'Cluster', {
      name: 'fidelity-eks',
      version: EKS_VERSION,
      roleArn: clusterRole.roleArn,
      resourcesVpcConfig: {
        subnetIds,
        // Public API endpoint so kubectl works from your Mac during the demo.
        // Access is still controlled by IAM access entries below.
        endpointPublicAccess: true,
        endpointPrivateAccess: true,
      },
      accessConfig: {
        // Access entries only; no aws-auth ConfigMap to edit by hand.
        authenticationMode: 'API',
        // The creator here is CloudFormation's deploy role, which nobody uses
        // interactively. Admin access is granted explicitly below instead.
        bootstrapClusterCreatorAdminPermissions: false,
      },
    });

    // ------------------------------------------------------------------
    // Who can run kubectl: exerciseuser (the same admin as Lake Formation).
    // Add the CodeBuild role here too if Phase 5 deploys from the pipeline.
    // ------------------------------------------------------------------
    const admin = new eks.CfnAccessEntry(this, 'AdminAccess', {
      clusterName: this.cluster.ref,
      principalArn: `arn:aws:iam::${this.account}:user/exerciseuser`,
      accessPolicies: [{
        policyArn: 'arn:aws:eks::aws:cluster-access-policy/AmazonEKSClusterAdminPolicy',
        accessScope: { type: 'cluster' },
      }],
    });
    admin.addDependency(this.cluster);

    // ------------------------------------------------------------------
    // Nodes: one small Graviton instance, scaling to 2 (decided Q1)
    // ------------------------------------------------------------------
    const nodeRole = new iam.Role(this, 'EksNodeRole', {
      roleName: 'FidelityEksNodeRole',
      assumedBy: new iam.ServicePrincipal('ec2.amazonaws.com'),
      managedPolicies: [
        'AmazonEKSWorkerNodePolicy',
        'AmazonEKS_CNI_Policy',
        'AmazonEC2ContainerRegistryReadOnly',
      ].map((name) => iam.ManagedPolicy.fromAwsManagedPolicyName(name)),
    });

    const nodegroup = new eks.CfnNodegroup(this, 'Nodegroup', {
      clusterName: this.cluster.ref,
      nodegroupName: 'fidelity-consumers',
      nodeRole: nodeRole.roleArn,
      subnets: subnetIds,
      amiType: 'AL2023_ARM_64_STANDARD',
      instanceTypes: ['t4g.small'],
      capacityType: 'ON_DEMAND',
      scalingConfig: { minSize: 1, desiredSize: 1, maxSize: 2 },
      updateConfig: { maxUnavailable: 1 },
    });
    nodegroup.addDependency(this.cluster);

    // ------------------------------------------------------------------
    // Add-ons. metrics-server is what the HPA reads CPU usage from; without
    // it `kubectl describe hpa` shows <unknown>. pod-identity-agent hands
    // pods their IAM credentials. (metrics-server as an EKS add-on is a
    // community add-on; if the name is rejected, install it with kubectl.)
    // ------------------------------------------------------------------
    for (const addonName of ['vpc-cni', 'kube-proxy', 'coredns', 'eks-pod-identity-agent', 'metrics-server']) {
      const addon = new eks.CfnAddon(this, `Addon-${addonName}`, {
        clusterName: this.cluster.ref,
        addonName,
        resolveConflicts: 'OVERWRITE',
      });
      // coredns and metrics-server need a node to schedule on.
      addon.addDependency(nodegroup);
    }

    // ------------------------------------------------------------------
    // Let pods reach Kafka. Managed-node-group nodes carry the cluster
    // security group, so allow 9098 from it into the Kafka group. Defined
    // here (not in the Kafka stack) so FidelityKafkaStack never depends on EKS.
    // ------------------------------------------------------------------
    new ec2.CfnSecurityGroupIngress(this, 'EksToKafka', {
      groupId: kafka.clientSecurityGroup.securityGroupId,
      sourceSecurityGroupId: this.cluster.attrClusterSecurityGroupId,
      ipProtocol: 'tcp',
      fromPort: KAFKA_IAM_PORT,
      toPort: KAFKA_IAM_PORT,
      description: 'Kafka IAM-auth traffic from fidelity-eks pods',
    });

    // ------------------------------------------------------------------
    // Pod roles, one per Kubernetes service account (least privilege)
    // ------------------------------------------------------------------
    const podRole = (id: string, roleName: string, description: string) =>
      new iam.Role(this, id, {
        roleName,
        description,
        assumedBy: new iam.ServicePrincipal('pods.eks.amazonaws.com'),
      });
    // Pod Identity needs sts:TagSession as well as sts:AssumeRole.
    const allowTagSession = (role: iam.Role) =>
      role.assumeRolePolicy?.addStatements(new iam.PolicyStatement({
        actions: ['sts:TagSession'],
        principals: [new iam.ServicePrincipal('pods.eks.amazonaws.com')],
      }));

    const lakeBucketArn = `arn:aws:s3:::fidelity-lake-${this.account}-${this.region}`;
    // FidelityStreamStorageStack (stays deployed). Referenced by name, not by
    // construct, so this demo stack never creates a CloudFormation export
    // dependency on it.
    const streamBucketArn = `arn:aws:s3:::fidelity-ticks-stream-${this.account}-${this.region}`;
    const tableArn = (name: string) => `arn:aws:dynamodb:${this.region}:${this.account}:table/${name}`;

    // Consumer: read market-ticks as group ticks-processor; write raw ticks
    // and rejects to the stream bucket, newest price per symbol to
    // LatestPrices, rejects to TicksDeadLetter. No MarketTicksV2 access: the
    // live stream already writes it, so writing it here duplicated trades.
    const consumerRole = podRole('ConsumerPodRole', 'TicksConsumerPodRole',
      'EKS ticks consumer: read market-ticks, write the stream bucket, LatestPrices and TicksDeadLetter');
    allowTagSession(consumerRole);
    consumerRole.addToPolicy(kafka.consumerPolicyStatement);
    consumerRole.addToPolicy(new iam.PolicyStatement({
      sid: 'WriteStreamBucket',
      actions: ['s3:PutObject'],
      resources: [`${streamBucketArn}/raw/ticks/*`, `${streamBucketArn}/rejected/*`],
    }));
    consumerRole.addToPolicy(new iam.PolicyStatement({
      sid: 'WriteLatestPrices',
      actions: ['dynamodb:PutItem'],   // conditional put; no read needed
      resources: [tableArn('LatestPrices')],
    }));
    consumerRole.addToPolicy(new iam.PolicyStatement({
      sid: 'WriteDeadLetter',
      actions: ['dynamodb:PutItem', 'dynamodb:BatchWriteItem'],
      resources: [tableArn('TicksDeadLetter')],
    }));

    // Replay Job: read last week's ticks from the lake, publish to market-ticks.
    const replayRole = podRole('ReplayPodRole', 'TicksReplayPodRole',
      'One-off replay Job: read the lake market_ticks prefix, publish to market-ticks');
    allowTagSession(replayRole);
    replayRole.addToPolicy(kafka.producerPolicyStatement);
    replayRole.addToPolicy(new iam.PolicyStatement({
      sid: 'ReadLakeTicks',
      actions: ['s3:GetObject'],
      resources: [`${lakeBucketArn}/curated/market_ticks/*`],
    }));
    replayRole.addToPolicy(new iam.PolicyStatement({
      sid: 'ListLakeTicks',
      actions: ['s3:ListBucket'],
      resources: [lakeBucketArn],
      conditions: { StringLike: { 's3:prefix': ['curated/market_ticks/*'] } },
    }));
    // Note: give the Job LAKE_BUCKET as an env var. Without it the script calls
    // s3:ListAllMyBuckets to find the bucket, which this role doesn't allow.

    // Create-topic Job: create market-ticks once.
    const adminRole = podRole('KafkaAdminPodRole', 'KafkaAdminPodRole',
      'One-off Job: create the market-ticks topic');
    allowTagSession(adminRole);
    adminRole.addToPolicy(kafka.adminPolicyStatement);

    // Lag-check Job: read-only view of the topic and the ticks-processor group.
    const lagRole = podRole('LagCheckPodRole', 'TicksLagCheckPodRole',
      'One-off Job: report ticks-processor partition assignment and lag (read-only)');
    allowTagSession(lagRole);
    lagRole.addToPolicy(kafka.monitorPolicyStatement);

    for (const [id, role, serviceAccount] of [
      ['ConsumerIdentity', consumerRole, CONSUMER_SERVICE_ACCOUNT],
      ['ReplayIdentity', replayRole, REPLAY_SERVICE_ACCOUNT],
      ['KafkaAdminIdentity', adminRole, KAFKA_ADMIN_SERVICE_ACCOUNT],
      ['LagCheckIdentity', lagRole, LAG_CHECK_SERVICE_ACCOUNT],
    ] as const) {
      const assoc = new eks.CfnPodIdentityAssociation(this, id, {
        clusterName: this.cluster.ref,
        namespace: K8S_NAMESPACE,
        serviceAccount,
        roleArn: role.roleArn,
      });
      assoc.addDependency(this.cluster);
    }

    // ------------------------------------------------------------------
    // Image repositories. The nodes can already pull from ECR (node role).
    // Deleted with the stack, images included, like everything else here.
    // ------------------------------------------------------------------
    const consumerRepo = new ecr.Repository(this, 'ConsumerRepo', {
      repositoryName: 'fidelity/ticks-consumer',
      removalPolicy: cdk.RemovalPolicy.DESTROY,
      emptyOnDelete: true,
    });
    const replayRepo = new ecr.Repository(this, 'ReplayRepo', {
      repositoryName: 'fidelity/ticks-replay',
      removalPolicy: cdk.RemovalPolicy.DESTROY,
      emptyOnDelete: true,
    });
    new cdk.CfnOutput(this, 'ConsumerRepoUri', { value: consumerRepo.repositoryUri });
    new cdk.CfnOutput(this, 'ReplayRepoUri', { value: replayRepo.repositoryUri });

    // ------------------------------------------------------------------
    // Outputs
    // ------------------------------------------------------------------
    new cdk.CfnOutput(this, 'ClusterName', { value: this.cluster.ref });
    new cdk.CfnOutput(this, 'KubeconfigCommand', {
      value: `aws eks update-kubeconfig --region ${this.region} --name ${this.cluster.ref}`,
    });
  }
}
