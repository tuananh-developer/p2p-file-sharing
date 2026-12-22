export interface TransferRateEstimate {
  bytesPerSecond: number | null;
  remainingSeconds: number | null;
}

interface TransferRateSample {
  status: string;
  totalBytes: number;
  lastBytes: number;
  lastObservedAt: number;
  windowBytes: number;
  windowStartedAt: number;
  smoothedBytesPerSecond: number | null;
}

const EMPTY_RATE: TransferRateEstimate = {
  bytesPerSecond: null,
  remainingSeconds: null,
};

const SAMPLE_WINDOW_MS = 750;
const SMOOTHING_NEW_SAMPLE_WEIGHT = 0.3;

export class TransferRateTracker {
  private readonly samples = new Map<string, TransferRateSample>();

  update(
    key: string,
    transferredBytes: number,
    totalBytes: number,
    status: string,
    now = Date.now(),
  ): TransferRateEstimate {
    if (
      !key ||
      !Number.isSafeInteger(transferredBytes) ||
      transferredBytes < 0 ||
      !Number.isSafeInteger(totalBytes) ||
      totalBytes < 0 ||
      !Number.isFinite(now)
    ) {
      return EMPTY_RATE;
    }

    if (status !== "TRANSFERRING") {
      if (["RECONNECTING", "CONNECTING", "QUEUED"].includes(status)) {
        this.samples.set(key, {
          status,
          totalBytes,
          lastBytes: transferredBytes,
          lastObservedAt: now,
          windowBytes: transferredBytes,
          windowStartedAt: now,
          smoothedBytesPerSecond: null,
        });
      } else {
        this.samples.delete(key);
      }
      return EMPTY_RATE;
    }

    if (transferredBytes >= totalBytes && totalBytes > 0) {
      this.samples.delete(key);
      return EMPTY_RATE;
    }

    const previous = this.samples.get(key);
    if (
      !previous ||
      previous.status !== "TRANSFERRING" ||
      previous.totalBytes !== totalBytes ||
      transferredBytes < previous.lastBytes ||
      now <= previous.lastObservedAt
    ) {
      this.samples.set(key, {
        status,
        totalBytes,
        lastBytes: transferredBytes,
        lastObservedAt: now,
        windowBytes: transferredBytes,
        windowStartedAt: now,
        smoothedBytesPerSecond: null,
      });
      return EMPTY_RATE;
    }

    let smoothedSpeed = previous.smoothedBytesPerSecond;
    const elapsedMs = now - previous.windowStartedAt;
    if (elapsedMs >= SAMPLE_WINDOW_MS) {
      const deltaBytes = transferredBytes - previous.windowBytes;
      if (deltaBytes > 0) {
        const measuredSpeed = deltaBytes / (elapsedMs / 1_000);
        smoothedSpeed =
          smoothedSpeed === null
            ? measuredSpeed
            : smoothedSpeed * (1 - SMOOTHING_NEW_SAMPLE_WEIGHT) +
              measuredSpeed * SMOOTHING_NEW_SAMPLE_WEIGHT;
      } else if (elapsedMs >= 2_000) {
        smoothedSpeed = 0;
      }
      this.samples.set(key, {
        status,
        totalBytes,
        lastBytes: transferredBytes,
        lastObservedAt: now,
        windowBytes: transferredBytes,
        windowStartedAt: now,
        smoothedBytesPerSecond: smoothedSpeed,
      });
    } else {
      this.samples.set(key, {
        ...previous,
        lastBytes: transferredBytes,
        lastObservedAt: now,
      });
    }

    const remainingBytes = Math.max(0, totalBytes - transferredBytes);
    return {
      bytesPerSecond: smoothedSpeed,
      remainingSeconds:
        smoothedSpeed !== null && smoothedSpeed > 0
          ? Math.ceil(remainingBytes / smoothedSpeed)
          : null,
    };
  }

  reset(key?: string): void {
    if (key) this.samples.delete(key);
    else this.samples.clear();
  }
}

export function formatTransferSpeed(bytesPerSecond: number | null): string {
  if (bytesPerSecond === null || !Number.isFinite(bytesPerSecond)) {
    return "Calculating speed…";
  }
  if (bytesPerSecond <= 0) return "0 B/s";
  return formatBytes(bytesPerSecond) + "/s";
}

export function formatTransferEta(seconds: number | null): string {
  if (seconds === null || !Number.isFinite(seconds) || seconds < 0) {
    return "Estimating time remaining…";
  }
  if (seconds < 60) return `${seconds}s remaining`;
  const minutes = Math.floor(seconds / 60);
  const remainingSeconds = seconds % 60;
  if (minutes < 60) return `${minutes}m ${remainingSeconds}s remaining`;
  const hours = Math.floor(minutes / 60);
  const remainingMinutes = minutes % 60;
  if (hours < 24) return `${hours}h ${remainingMinutes}m remaining`;
  const days = Math.floor(hours / 24);
  return `${days}d ${hours % 24}h remaining`;
}

function formatBytes(value: number): string {
  const units = ["B", "KB", "MB", "GB", "TB"];
  const index = Math.max(
    0,
    Math.min(
      Math.floor(Math.log(value) / Math.log(1024)),
      units.length - 1,
    ),
  );
  return (
    (value / Math.pow(1024, index)).toFixed(index === 0 ? 0 : 1) +
    " " +
    (units[index] ?? "B")
  );
}
