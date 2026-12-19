// The SDK trims a local activity's message and failure type as PHP's trim
// does, because Native records them trimmed.

import assert from 'node:assert/strict';
import { test } from 'node:test';

import { phpTrim } from '../src/php-trim.ts';

test('phpTrim strips the characters PHP strips, at both ends only', () => {
  assert.equal(phpTrim(' \t\n\r\u0000\u000B boom \u000B\u0000\r\n\t '), 'boom');
  assert.equal(phpTrim('a \u0000 b'), 'a \u0000 b');
  assert.equal(phpTrim('\u000C x '), '\u000C x ');
  assert.equal(phpTrim(' \t\u0000'), '');
  assert.equal(phpTrim(''), '');
});
