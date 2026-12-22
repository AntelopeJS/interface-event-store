import { randomBytes } from "node:crypto";

const MAX_SEQUENCE = 0xfff;
const VERSION_7 = 0x7000;
const VARIANT = 0x80;
const VARIANT_MASK = 0x3f;

let lastMs = 0;
let sequence = 0;

/**
 * A UUIDv7 greater than every id this process made before, so events appended
 * together under one date keep the order of their batch.
 */
export function nextEventId(): string {
  const now = Date.now();
  if (now > lastMs) {
    lastMs = now;
    sequence = 0;
  } else if (sequence < MAX_SEQUENCE) {
    sequence += 1;
  } else {
    lastMs += 1;
    sequence = 0;
  }
  const random = randomBytes(8);
  random[0] = (random[0] & VARIANT_MASK) | VARIANT;
  const time = lastMs.toString(16).padStart(12, "0");
  const tail = random.toString("hex");
  return [
    time.slice(0, 8),
    time.slice(8),
    (VERSION_7 | sequence).toString(16),
    tail.slice(0, 4),
    tail.slice(4),
  ].join("-");
}
