import * as cdk from 'aws-cdk-lib/core';
import * as codebuild from 'aws-cdk-lib/aws-codebuild';
import * as iam from 'aws-cdk-lib/aws-iam';
import * as sns from 'aws-cdk-lib/aws-sns';
import * as subscriptions from 'aws-cdk-lib/aws-sns-subscriptions';
import * as events from 'aws-cdk-lib/aws-events';
import * as targets from 'aws-cdk-lib/aws-events-targets';
import * as codepipeline from 'aws-cdk-lib/aws-codepipeline';
import {
  CodePipeline,
  CodePipelineSource,
  CodeBuildStep,
  ManualApprovalStep,
  ShellStep,
} from 'aws-cdk-lib/pipelines';
import { Construct } from 'constructs';
import { FidelityAppStage } from './stage';

export interface FidelityPipelineStackProps extends cdk.StackProps {
  /** GitHub "owner/repo" */
  readonly repo: string;
  readonly branch: string;
  /** UUID at the end of the CodeConnections ARN (the account ID is added at synth time). */
  readonly connectionId: string;
  readonly alertEmail: string;
}

/**
 * CI/CD for the fidelity-pipeline app (Phase 4).
 *
 * Push to main -> Synth (npm ci, tests, cdk synth) -> UpdatePipeline (self-mutate)
 * -> Assets -> Prod: Network, Data (manual approval before executing its
 * change set), Ingest -> post-deploy smoke test (invoke PullFidelityPortfolio).
 */
export class FidelityPipelineStack extends cdk.Stack {
  constructor(scope: Construct, id: string, props: FidelityPipelineStackProps) {
    super(scope, id, props);

    const connectionArn =
      `arn:aws:codeconnections:${this.region}:${this.account}:connection/${props.connectionId}`;

    const source = CodePipelineSource.connection(props.repo, props.branch, {
      connectionArn,
      triggerOnPush: true,
    });

    // ARM build image so the arm64 Lambda bundle builds natively (no emulation).
    const armBuild: codebuild.BuildEnvironment = {
      buildImage: codebuild.LinuxArmBuildImage.AMAZON_LINUX_2_STANDARD_3_0,
      computeType: codebuild.ComputeType.SMALL,
      privileged: true, // Docker, for Lambda asset bundling
    };

    const pipeline = new CodePipeline(this, 'Pipeline', {
      pipelineName: 'FidelityPipeline',
      pipelineType: codepipeline.PipelineType.V2,
      crossAccountKeys: false,
      dockerEnabledForSynth: true,
      // Asset publishing builds the arm64 market-stream image, so it needs an
      // ARM build host with Docker (privileged) to avoid slow/broken emulation.
      assetPublishingCodeBuildDefaults: {
        buildEnvironment: armBuild,
      },
      publishAssetsInParallel: false,
      synth: new ShellStep('Synth', {
        input: source,
        commands: [
          'cd infra',
          'npm ci',
          'npm run build',
          'npx jest --ci',
          'npx cdk synth',
        ],
        primaryOutputDirectory: 'infra/cdk.out',
      }),
      synthCodeBuildDefaults: {
        buildEnvironment: armBuild,
        // Lets synth do Vpc.fromLookup through the CDK lookup role, so
        // cdk.context.json (which contains the account ID) stays out of git.
        rolePolicy: [
          new iam.PolicyStatement({
            actions: ['sts:AssumeRole'],
            resources: [`arn:aws:iam::${this.account}:role/cdk-*-lookup-role-*`],
          }),
        ],
      },
    });

    const prod = new FidelityAppStage(this, 'Prod', {
      env: { account: this.account, region: this.region },
    });

    pipeline.addStage(prod, {
      stackSteps: [
        {
          // Approve before CloudFormation executes any change to the tables.
          stack: prod.dataStack,
          changeSet: [
            new ManualApprovalStep('ApproveDataStackChanges', {
              comment: 'Review the FidelityDataStack change set (tables) before it runs.',
            }),
          ],
        },
      ],
      post: [
        new CodeBuildStep('SmokeTestPullPortfolio', {
          commands: [
            'aws lambda invoke --function-name PullFidelityPortfolio --cli-binary-format raw-in-base64-out --payload "{}" out.json > meta.json',
            'cat meta.json',
            'if grep -q FunctionError meta.json; then echo "Lambda returned an error"; cat out.json; exit 1; fi',
            'grep -q \'"statusCode": *200\' out.json || (echo "Unexpected response"; cat out.json; exit 1)',
            'echo "Smoke test passed"',
          ],
          rolePolicyStatements: [
            new iam.PolicyStatement({
              actions: ['lambda:InvokeFunction'],
              resources: [
                `arn:aws:lambda:${this.region}:${this.account}:function:PullFidelityPortfolio`,
              ],
            }),
          ],
        }),
      ],
    });

    // Build now so notifications can be attached to the underlying pipeline.
    pipeline.buildPipeline();

    const alerts = new sns.Topic(this, 'PipelineAlerts', {
      topicName: 'fidelity-pipeline-alerts',
      displayName: 'Fidelity pipeline',
    });
    alerts.addSubscription(new subscriptions.EmailSubscription(props.alertEmail));

    // EventBridge rules instead of CodeStar Notifications (notifyOn), which
    // failed with "Invalid request" on first use in this account.
    const pipelineName = pipeline.pipeline.pipelineName;

    new events.Rule(this, 'PipelineStateAlerts', {
      ruleName: 'fidelity-pipeline-state',
      eventPattern: {
        source: ['aws.codepipeline'],
        detailType: ['CodePipeline Pipeline Execution State Change'],
        detail: { pipeline: [pipelineName], state: ['FAILED', 'SUCCEEDED'] },
      },
      targets: [
        new targets.SnsTopic(alerts, {
          message: events.RuleTargetInput.fromText(
            `FidelityPipeline run ${events.EventField.fromPath('$.detail.state')} ` +
            `(execution ${events.EventField.fromPath('$.detail.execution-id')})`,
          ),
        }),
      ],
    });

    new events.Rule(this, 'PipelineApprovalAlerts', {
      ruleName: 'fidelity-pipeline-approval',
      eventPattern: {
        source: ['aws.codepipeline'],
        detailType: ['CodePipeline Action Execution State Change'],
        detail: {
          pipeline: [pipelineName],
          state: ['STARTED'],
          type: { category: ['Approval'] },
        },
      },
      targets: [
        new targets.SnsTopic(alerts, {
          message: events.RuleTargetInput.fromText(
            `FidelityPipeline is waiting for approval: ${events.EventField.fromPath('$.detail.action')}. ` +
            'Open CodePipeline > FidelityPipeline in the AWS console to approve.',
          ),
        }),
      ],
    });
  }
}
