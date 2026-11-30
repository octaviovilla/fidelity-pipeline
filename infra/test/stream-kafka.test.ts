import * as cdk from 'aws-cdk-lib/core';
import { Template } from 'aws-cdk-lib/assertions';
import { FidelityKafkaStack } from '../lib/kafka-stack';
import { FidelityStreamStack } from '../lib/stream-stack';

// Phase 2: the live stream also publishes to market-ticks. The existing
// FidelityStreamStack tests (fidelity-pipeline.test.ts) cover it with Kafka
// off; these cover it with Kafka on.

const env = { account: '111122223333', region: 'us-east-1' };
const ZONES = ['us-east-1a', 'us-east-1b', 'us-east-1c'];
const BOOTSTRAP = 'b-1.example.kafka.us-east-1.amazonaws.com:9098,b-2.example.kafka.us-east-1.amazonaws.com:9098';

function makeApp(): cdk.App {
  return new cdk.App({
    context: {
      'aws:cdk:bundling-stacks': [],
      'vpc-provider:account=111122223333:filter.isDefault=true:region=us-east-1:returnAsymmetricSubnets=true': {
        vpcId: 'vpc-0123456789abcdef0',
        vpcCidrBlock: '172.31.0.0/16',
        availabilityZones: ZONES,
        subnetGroups: [{
          type: 'Public',
          name: 'Public',
          subnets: ZONES.map((az, i) => ({
            subnetId: `subnet-0${i}23456789abcdef0`,
            cidr: `172.31.${i * 16}.0/20`,
            availabilityZone: az,
            routeTableId: 'rtb-0123456789abcdef0',
          })),
        }],
      },
    },
  });
}

const containerEnv = (template: Template): Record<string, string> => {
  const td = Object.values(template.findResources('AWS::ECS::TaskDefinition'))[0] as any;
  const vars = td.Properties.ContainerDefinitions[0].Environment as { Name: string; Value: any }[];
  return Object.fromEntries(vars.map((v) => [v.Name, v.Value]));
};

describe('FidelityStreamStack with Phase 2 Kafka publishing', () => {
  let template: Template;

  beforeAll(() => {
    const app = makeApp();
    const kafka = new FidelityKafkaStack(app, 'FidelityKafkaStack', { env });
    const stream = new FidelityStreamStack(app, 'FidelityStreamStack', {
      env, kafka, mskBootstrapServers: BOOTSTRAP,
    });
    template = Template.fromStack(stream);
  });

  test('task gets the bootstrap servers and topic', () => {
    const e = containerEnv(template);
    expect(e.MSK_BOOTSTRAP_SERVERS).toBe(BOOTSTRAP);
    expect(e.MARKET_TICKS_TOPIC).toBe('market-ticks');
    // DynamoDB settings unchanged
    expect(e.TICKS_TABLE).toBe('MarketTicksV2');
  });

  test('MarketStreamRole can write to Kafka but not read or join consumer groups', () => {
    const policies = Object.values(template.findResources('AWS::IAM::Policy')) as any[];
    const statements = policies.flatMap((p) => p.Properties.PolicyDocument.Statement);
    const kafkaActions = statements
      .flatMap((s: any) => [].concat(s.Action))
      .filter((a: string) => a.startsWith('kafka-cluster:'))
      .sort();
    expect(kafkaActions).toEqual(['kafka-cluster:Connect', 'kafka-cluster:DescribeTopic', 'kafka-cluster:WriteData']);
    // DynamoDB write access still there
    expect(JSON.stringify(statements)).toContain('dynamodb:BatchWriteItem');
  });

  test('service carries both its own security group and the Kafka client group', () => {
    const svc = Object.values(template.findResources('AWS::ECS::Service'))[0] as any;
    const sgs = svc.Properties.NetworkConfiguration.AwsvpcConfiguration.SecurityGroups;
    expect(sgs).toHaveLength(2);
    expect(JSON.stringify(sgs)).toContain('Fn::ImportValue'); // the Kafka stack's group, imported
  });

  test('still runs exactly one task, never two at once', () => {
    template.hasResourceProperties('AWS::ECS::Service', {
      DesiredCount: 1,
      DeploymentConfiguration: { MinimumHealthyPercent: 0, MaximumPercent: 100 },
    });
  });
});

describe('FidelityStreamStack with the Kafka stack but no bootstrap string', () => {
  test('passing kafka without bootstrap servers leaves publishing off', () => {
    const app = makeApp();
    const kafka = new FidelityKafkaStack(app, 'FidelityKafkaStack', { env });
    const stream = new FidelityStreamStack(app, 'FidelityStreamStack', { env, kafka });
    expect(containerEnv(Template.fromStack(stream)).MSK_BOOTSTRAP_SERVERS).toBe('');
  });
});
