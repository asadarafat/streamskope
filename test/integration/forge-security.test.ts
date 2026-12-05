import { execFile } from "node:child_process";
import { promisify } from "node:util";

import { expect, it } from "vitest";

const execute = promisify(execFile);

async function signatureBehavior(root: string): Promise<unknown> {
  // Node creates the signatures independently of Forge. The malformed signature
  // is over an explicitly constructed DigestInfo, not a snapshot of patch text.
  const { stdout } = await execute(
    process.execPath,
    [
      "--input-type=commonjs",
      "-e",
      `
    const { createHash, generateKeyPairSync, privateEncrypt, verify, constants } = require('node:crypto');
    const forge = require('node-forge');
    const { privateKey, publicKey } = generateKeyPairSync('rsa', { modulusLength: 1024 });
    const data = Buffer.from('StreamSkope independent RSA verifier regression');
    const hash = createHash('sha256').update(data).digest();
    const der = (tag, content) => Buffer.concat([Buffer.from([tag, content.length]), content]);
    const oid = Buffer.from('0609608648016503040201', 'hex');
    const key = forge.pki.publicKeyFromPem(publicKey.export({ type: 'spki', format: 'pem' }));
    const results = {};
    for (const [name, suffix] of [['canonical', '0500'], ['noNull', ''], ['garbageWithNull', '05000401ff'], ['garbageWithoutNull', '0401ff']]) {
      const algorithm = Buffer.concat([oid, Buffer.from(suffix, 'hex')]);
      const digestInfo = der(0x30, Buffer.concat([der(0x30, algorithm), der(0x04, hash)]));
      const signature = privateEncrypt({ key: privateKey, padding: constants.RSA_PKCS1_PADDING }, digestInfo);
      let accepted = false;
      try { accepted = key.verify(hash.toString('binary'), signature.toString('binary')); } catch {}
      results[name] = { forge: accepted, native: verify('sha256', data, publicKey, signature) };
    }
    process.stdout.write(JSON.stringify(results));
  `,
    ],
    { cwd: root, timeout: 15_000 },
  );
  return JSON.parse(stdout) as unknown;
}

it("rejects malformed RSA DigestAlgorithm values in the unmodified upstream verifier", async () => {
  expect(await signatureBehavior(process.cwd())).toEqual({
    canonical: { forge: true, native: true },
    noNull: { forge: true, native: false },
    garbageWithNull: { forge: false, native: false },
    garbageWithoutNull: { forge: false, native: false },
  });
});
