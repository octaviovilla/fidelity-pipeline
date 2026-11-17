module.exports = {
  testEnvironment: 'node',
  roots: ['<rootDir>/test'],
  testMatch: ['**/*.test.ts'],
  transform: {
    '^.+\\.tsx?$': ['@swc/jest']
  },
  setupFilesAfterEnv: ['aws-cdk-lib/testhelpers/jest-autoclean'],
  // Skip Docker bundling during unit tests: CDK skips bundling any stack
  // whose name is not in CDK_BUNDLING_STACKS. Empty string = skip all.
  testEnvironmentOptions: {},
  globals: {},
};
