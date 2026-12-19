// Jest runs with --experimental-vm-modules (see run-jest.mjs), so the .mjs
// test is an ES module. The .cjs test require()s the ES module package,
// which Jest 30 supports on Node.js 24.9 and later.
const [major, minor] = process.versions.node.split('.').map(Number);
const requireEsm = major > 24 || (major === 24 && minor >= 9);

export default {
  testEnvironment: 'node',
  testMatch: ['<rootDir>/smoke.test.mjs', ...(requireEsm ? ['<rootDir>/smoke-cjs.test.cjs'] : [])],
  transform: {},
};
