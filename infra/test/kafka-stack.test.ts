import * as cdk from 'aws-cdk-lib/core';
import { Template } from 'aws-cdk-lib/assertions';
import {
  FidelityKafkaStack,
  KAFKA_AVAILABILITY_ZONES,
  KAFKA_IAM_PORT,
  MARKET_TICKS_TOPIC_NAME,
  TICKS_CONSUMER_GROUP_NAME,
} from '../lib/kafka-stack';

// ---------------------------------------------------------------------------
// Fake default VPC with one public subnet in each of 6 zones, like the real
// default VPC in us-east-1. The shared makeApp() in fidelity-pipeline.test.ts
// only has one zone, which can't show that the stack picks exactly the 3
// zones in KAFKA_AVAILABILITY_ZONES.
// ---------------------------------------------------------------------------

const env = { account: '111122223333', region: 'us-east-1' };

const ZONES = ['us-east-1a', 'us-east-1b', 'us-east-1c', 'us-east-1d', 'us-east-1e', 'us-east-1f'];
const subnetIdFor = (az: string) => `subnet-${az.slice(-1)}`; // us-east-1a -> subnet-a

function makeApp(): cdk.App {
  return new cdk.App({
    context: {
      'aws:cdk:bundling-stacks': [],
      'vpc-provider:account=111122223333:filter.isDefault=true:region=us-east-1:returnAsymmetricSubnets=true': {
        // Must match the real VPC ID format (vpc- + 8 or 17 hex chars), or CDK's template validation warns (E1151).
        vpcId: 'vpc-0123456789abcdef0',
        vpcCidrBlock: '172.31.0.0/16',
        availabilityZones: ZONES,
        subnetGroups: [
          {
            type: 'Public',
            name: 'Public',
            subnets: ZONES.map((az, i) => ({
              subnetId: subnetIdFor(az),
              cidr: `172.31.${i * 16}.0/20`,
              availabilityZone: az,
              routeTableId: 'rtb-aaaa',
            })),
          },
        ],
      },
    },
  });
}

describe('FidelityKafkaStack', () => {
  let stack: FidelityKafkaStack;
  let template: Template;

  beforeAll(() => {
    stack = new FidelityKafkaStack(makeApp(), 'FidelityKafkaStack', { env });
    template = Template.fromStack(stack);
  });

  // ---- cluster ------------------------------------------------------------

  test('creates exactly one provisioned MSK cluster named fidelity-ticks, and no Serverless cluster', () => {
    template.resourceCountIs('AWS::MSK::Cluster', 1);
    template.resourceCountIs('AWS::MSK::ServerlessCluster', 0);
    template.hasResourceProperties('AWS::MSK::Cluster', {
      ClusterName: 'fidelity-ticks',
    });
  });

  test('3 kafka.t3.small brokers on the recommended Kafka version', () => {
    template.hasResourceProperties('AWS::MSK::Cluster', {
      KafkaVersion: '3.9.x',
      NumberOfBrokerNodes: 3,
      BrokerNodeGroupInfo: {
        InstanceType: 'kafka.t3.small',
        StorageInfo: { EBSStorageInfo: { VolumeSize: 10 } },
      },
    });
  });

  test('IAM auth only, with TLS between clients and brokers and between brokers', () => {
    template.hasResourceProperties('AWS::MSK::Cluster', {
      ClientAuthentication: { Sasl: { Iam: { Enabled: true } }, Unauthenticated: { Enabled: false } },
      EncryptionInfo: { EncryptionInTransit: { ClientBroker: 'TLS', InCluster: true } },
    });
  });

  test('broker count is a multiple of the zone count, so every zone gets a broker', () => {
    const cluster = Object.values(template.findResources('AWS::MSK::Cluster'))[0] as any;
    const zones = cluster.Properties.BrokerNodeGroupInfo.ClientSubnets.length;
    expect(cluster.Properties.NumberOfBrokerNodes % zones).toBe(0);
  });

  test('uses exactly one subnet in each of the 3 chosen zones, and none elsewhere', () => {
    const cluster = Object.values(template.findResources('AWS::MSK::Cluster'))[0] as any;
    const subnetIds: string[] = cluster.Properties.BrokerNodeGroupInfo.ClientSubnets;

    expect(KAFKA_AVAILABILITY_ZONES).toHaveLength(3);
    expect([...subnetIds].sort()).toEqual(KAFKA_AVAILABILITY_ZONES.map(subnetIdFor).sort());
  });

  test('never uses us-east-1e (use1-az3 in this account)', () => {
    // us-east-1e maps to use1-az3 in this account (checked 2026-11-29).
    expect(KAFKA_AVAILABILITY_ZONES).not.toContain('us-east-1e');
  });

  test('brokers are attached to the shared fidelity-kafka-clients security group', () => {
    template.hasResourceProperties('AWS::EC2::SecurityGroup', {
      GroupName: 'fidelity-kafka-clients',
    });
    const sgLogicalId = Object.keys(template.findResources('AWS::EC2::SecurityGroup'))[0];
    template.hasResourceProperties('AWS::MSK::Cluster', {
      BrokerNodeGroupInfo: { SecurityGroups: [{ 'Fn::GetAtt': [sgLogicalId, 'GroupId'] }] },
    });
  });

  test('security group lets in only Kafka IAM traffic (9098) from itself', () => {
    const sg = Object.values(template.findResources('AWS::EC2::SecurityGroup'))[0] as any;
    expect(sg.Properties.SecurityGroupIngress).toBeUndefined();

    // A rule whose source is its own group is emitted as a separate resource.
    const sgLogicalId = Object.keys(template.findResources('AWS::EC2::SecurityGroup'))[0];
    const ingress = Object.values(template.findResources('AWS::EC2::SecurityGroupIngress')) as any[];
    expect(ingress).toHaveLength(1);
    expect(ingress[0].Properties).toMatchObject({
      IpProtocol: 'tcp',
      FromPort: KAFKA_IAM_PORT,
      ToPort: KAFKA_IAM_PORT,
      GroupId: { 'Fn::GetAtt': [sgLogicalId, 'GroupId'] },
      SourceSecurityGroupId: { 'Fn::GetAtt': [sgLogicalId, 'GroupId'] },
    });
  });

  test('cluster is not retained, so teardown actually deletes it (demo-window build)', () => {
    const cluster = Object.values(template.findResources('AWS::MSK::Cluster'))[0] as any;
    expect(cluster.DeletionPolicy).toBeUndefined();
    expect(cluster.UpdateReplacePolicy).toBeUndefined();
  });

  test('exports the cluster ARN for the producer and consumer stacks', () => {
    template.hasOutput('ClusterArn', {
      Value: { 'Fn::GetAtt': ['TicksCluster', 'Arn'] },
      Export: { Name: 'FidelityKafkaStack-ClusterArn' },
    });
  });

  test('creates no IAM roles (policy statements are attached in Phases 2 and 3)', () => {
    template.resourceCountIs('AWS::IAM::Role', 0);
    template.resourceCountIs('AWS::IAM::Policy', 0);
  });

  // ---- reusable IAM policy statements -------------------------------------

  // The statements aren't in this stack's template until another stack
  // attaches them, so resolve them directly.
  const resolveStatement = (s: any) => stack.resolve(s.toStatementJson());
  // Compare actions as sorted lists, so the tests don't depend on the order CDK emits them in.
  const actionsOf = (s: any): string[] => [].concat(resolveStatement(s).Action).sort();

  test('producer statement can connect and write, but not read or touch consumer groups', () => {
    const json = resolveStatement(stack.producerPolicyStatement);
    expect(actionsOf(stack.producerPolicyStatement)).toEqual([
      'kafka-cluster:Connect',
      'kafka-cluster:DescribeTopic',
      'kafka-cluster:WriteData',
    ]);
    expect(JSON.stringify(json)).not.toContain('/group/');
  });

  test('consumer statement can read and manage only the ticks-processor group', () => {
    const json = resolveStatement(stack.consumerPolicyStatement);
    expect(actionsOf(stack.consumerPolicyStatement)).toEqual([
      'kafka-cluster:AlterGroup',
      'kafka-cluster:Connect',
      'kafka-cluster:DescribeGroup',
      'kafka-cluster:DescribeTopic',
      'kafka-cluster:ReadData',
    ]);
    expect(JSON.stringify(json)).not.toContain('WriteData');
    expect(JSON.stringify(json)).toContain(`/${TICKS_CONSUMER_GROUP_NAME}`);
  });

  test('admin statement can create the topic, and nothing else', () => {
    expect(actionsOf(stack.adminPolicyStatement)).toEqual([
      'kafka-cluster:Connect',
      'kafka-cluster:CreateTopic',
      'kafka-cluster:DescribeTopic',
    ]);
    expect(JSON.stringify(resolveStatement(stack.adminPolicyStatement))).not.toContain(':group/');
  });

  test('monitor statement is read-only: describe topic and group, no read or write', () => {
    expect(actionsOf(stack.monitorPolicyStatement)).toEqual([
      'kafka-cluster:Connect',
      'kafka-cluster:DescribeGroup',
      'kafka-cluster:DescribeTopic',
    ]);
    expect(JSON.stringify(resolveStatement(stack.monitorPolicyStatement))).toContain(`/${TICKS_CONSUMER_GROUP_NAME}`);
  });

  test('topic and group ARNs use MSK IAM format: <type>/<cluster name>/<cluster uuid>/<name>', () => {
    // arn:aws:kafka:<region>:<account>:topic/fidelity-ticks/<uuid>/market-ticks
    // arn:aws:kafka:<region>:<account>:group/fidelity-ticks/<uuid>/ticks-processor
    // The UUID is element 2 of the cluster ARN split on "/". A previous
    // version appended /topic/... to the cluster ARN, which matched nothing
    // and failed live with GroupAuthorizationFailedError.
    const uuid = { 'Fn::Select': [2, { 'Fn::Split': ['/', { 'Fn::GetAtt': ['TicksCluster', 'Arn'] }] }] };
    const arnFor = (type: string, name: string) => ({
      'Fn::Join': ['', [
        'arn:', { Ref: 'AWS::Partition' }, `:kafka:us-east-1:111122223333:${type}/fidelity-ticks/`,
        uuid, `/${name}`,
      ]],
    });
    const topicArn = arnFor('topic', MARKET_TICKS_TOPIC_NAME);
    const groupArn = arnFor('group', TICKS_CONSUMER_GROUP_NAME);

    for (const s of [stack.producerPolicyStatement, stack.consumerPolicyStatement,
                     stack.adminPolicyStatement, stack.monitorPolicyStatement]) {
      const resources: any[] = resolveStatement(s).Resource;
      expect(resources).toContainEqual(topicArn);
      expect(JSON.stringify(resources)).not.toContain('/topic/market-ticks"');   // old, wrong shape
    }
    expect(resolveStatement(stack.consumerPolicyStatement).Resource).toContainEqual(groupArn);
    expect(resolveStatement(stack.monitorPolicyStatement).Resource).toContainEqual(groupArn);
  });
});
