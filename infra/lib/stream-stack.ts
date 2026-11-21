import * as cdk from 'aws-cdk-lib/core';
import * as iam from 'aws-cdk-lib/aws-iam';
import * as secretsmanager from 'aws-cdk-lib/aws-secretsmanager';
import { Construct } from 'constructs';

/**
 * Step S1: least-privilege role for the market stream (EC2 AlpacaMarketStream
 * now, Fargate later). Creates the role and an instance profile only.
 * Attaching the profile to the instance is a one-time manual step
 * (see docs/phase3-runbook.md), because the instance itself isn't managed by CDK.
 */
export class FidelityStreamStack extends cdk.Stack {
  public readonly role: iam.Role;

  constructor(scope: Construct, id: string, props?: cdk.StackProps) {
    super(scope, id, props);

    // Both tables during the move to MarketTicksV2; drop MarketTicks after cutover.
    const ticksTableArns = ['MarketTicks', 'MarketTicksV2'].map(
      (t) => `arn:aws:dynamodb:${this.region}:${this.account}:table/${t}`,
    );

    this.role = new iam.Role(this, 'MarketStreamRole', {
      roleName: 'MarketStreamRole',
      description: 'Least-privilege role for the Alpaca market stream',
      assumedBy: new iam.CompositePrincipal(
        new iam.ServicePrincipal('ec2.amazonaws.com'),
        new iam.ServicePrincipal('ecs-tasks.amazonaws.com'),
      ),
    });

    this.role.addToPolicy(new iam.PolicyStatement({
      sid: 'WriteTicks',
      actions: ['dynamodb:PutItem', 'dynamodb:BatchWriteItem'],
      resources: ticksTableArns,
    }));

    secretsmanager.Secret
      .fromSecretNameV2(this, 'AlpacaSecret', 'fidelity-pipeline/alpaca')
      .grantRead(this.role);

    new iam.CfnInstanceProfile(this, 'MarketStreamInstanceProfile', {
      instanceProfileName: 'MarketStreamInstanceProfile',
      roles: [this.role.roleName],
    });
  }
}
