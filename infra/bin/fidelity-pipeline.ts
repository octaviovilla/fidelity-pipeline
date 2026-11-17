#!/usr/bin/env node
import * as cdk from 'aws-cdk-lib/core';
import { FidelityNetworkStack } from '../lib/network-stack';
import { FidelityDataStack } from '../lib/data-stack';
import { FidelityIngestStack } from '../lib/ingest-stack';

const app = new cdk.App();

const env: cdk.Environment = {
  account: process.env.CDK_DEFAULT_ACCOUNT,
  region: 'us-east-1',
};

new FidelityNetworkStack(app, 'FidelityNetworkStack', { env });
new FidelityDataStack(app, 'FidelityDataStack', { env });
new FidelityIngestStack(app, 'FidelityIngestStack', { env });
