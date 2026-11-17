import * as cdk from 'aws-cdk-lib/core';
import * as ec2 from 'aws-cdk-lib/aws-ec2';
import { Construct } from 'constructs';

export class FidelityNetworkStack extends cdk.Stack {
  public readonly vpc: ec2.IVpc;

  constructor(scope: Construct, id: string, props?: cdk.StackProps) {
    super(scope, id, props);

    // Look up the existing default VPC — no resources are created here.
    this.vpc = ec2.Vpc.fromLookup(this, 'DefaultVpc', { isDefault: true });

    // -----------------------------------------------------------------------
    // VPC Flow Log — fl-0effc84b997d0a75e (live, hand-made)
    //
    // The live flow log already exists and is ACTIVE. Defining it here would
    // cause CloudFormation to create a *second* flow log on import, duplicating
    // fl-0effc84b997d0a75e.
    //
    // Strategy: leave this commented out behind a context flag `manageFlowLog`
    // (default false). After Phase 2 import we can enable the flag, let CDK
    // create a new flow log, delete the hand-made one, and do a cdk import of
    // the new resource in a later phase.
    //
    // To enable:
    //   cdk synth -c manageFlowLog=true
    // -----------------------------------------------------------------------
    const manageFlowLog = this.node.tryGetContext('manageFlowLog') === 'true';
    if (manageFlowLog) {
      new ec2.FlowLog(this, 'VpcFlowLog', {
        resourceType: ec2.FlowLogResourceType.fromVpc(this.vpc),
        trafficType: ec2.FlowLogTrafficType.ALL,
        destination: ec2.FlowLogDestination.toCloudWatchLogs(),
      });
    }

    // ---------------------------------------------------------------------------
    // Placeholder resource: CloudFormation rejects a template that contains only
    // Outputs (no Resources). WaitConditionHandle is free and has no side effects.
    // Remove this once the VPC flow log is managed by CDK (see manageFlowLog above).
    // ---------------------------------------------------------------------------
    new cdk.CfnResource(this, 'Placeholder', {
      type: 'AWS::CloudFormation::WaitConditionHandle',
    });

    // Export the VPC ID so other stacks can reference it without a live lookup.
    new cdk.CfnOutput(this, 'VpcId', {
      value: this.vpc.vpcId,
      exportName: 'FidelityNetworkStack-VpcId',
    });
  }
}
