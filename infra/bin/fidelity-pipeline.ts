#!/usr/bin/env node
import * as cdk from 'aws-cdk-lib/core';
import { FidelityPipelineStack } from '../lib/pipeline-stack';

const app = new cdk.App();

const env: cdk.Environment = {
  account: process.env.CDK_DEFAULT_ACCOUNT,
  region: 'us-east-1',
};

// The pipeline is the only top-level stack. It deploys FidelityNetworkStack,
// FidelityDataStack and FidelityIngestStack through its "Prod" stage
// (see lib/stage.ts). Deploy it once by hand; after that, push to main.
new FidelityPipelineStack(app, 'FidelityPipelineStack', {
  env,
  repo: 'octaviovilla/fidelity-pipeline',
  branch: 'main',
  connectionId: 'b84ffd73-fe5e-4c87-9503-29c6e26b2058',
  alertEmail: 'vi.octavio11@gmail.com',
});
