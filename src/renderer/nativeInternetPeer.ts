import type {
  InternetIncomingFileOffer,
  InternetPeerSessionCallbacks,
  InternetPeerSessionController,
  InternetSessionSnapshot,
  InternetTransferProgress,
  IceTransportPolicyMode,
} from "./internetPeer";
import type { P2PBridgeApi } from "../../electron/shared/contracts";

type NativeSessionApi = NonNullable<P2PBridgeApi["internetSession"]>;

const initialSnapshot = (): InternetSessionSnapshot => ({
  status: "IDLE",
  invite: null,
  authenticationCode: null,
  localConfirmed: false,
  remoteConfirmed: false,
  secure: false,
  detail: "No Internet peer session.",
  iceTransportPolicy: "all",
  selectedRoute: "UNKNOWN",
  localCandidateType: null,
  remoteCandidateType: null,
});

export class NativeInternetPeerSession implements InternetPeerSessionController {
  private readonly unsubscribe: () => void;
  private snapshotValue: InternetSessionSnapshot = initialSnapshot();
  private incomingOffer: InternetIncomingFileOffer | null = null;
  private closed = false;
  private terminal = false;

  constructor(
    private readonly bridge: NativeSessionApi,
    private readonly callbacks: InternetPeerSessionCallbacks,
    onEvent: P2PBridgeApi["onEvent"],
  ) {
    this.unsubscribe = onEvent(({ event, data }) => {
      switch (event) {
        case "internetStateChanged":
          this.snapshotValue = data as unknown as InternetSessionSnapshot;
          this.callbacks.onState(this.snapshotValue);
          if (
            this.snapshotValue.status === "CLOSED" ||
            this.snapshotValue.status === "FAILED"
          ) {
            this.terminal = true;
            this.incomingOffer = null;
            this.callbacks.onIncomingFile(null);
            this.unsubscribe();
          }
          break;
        case "internetIncomingFileOffer":
          this.incomingOffer =
            typeof data.transferId === "string"
              ? (data as unknown as InternetIncomingFileOffer)
              : null;
          this.callbacks.onIncomingFile(this.incomingOffer);
          break;
        case "internetTransferProgress":
          this.callbacks.onProgress(data as unknown as InternetTransferProgress);
          break;
        case "internetError":
          this.callbacks.onError(
            typeof data.message === "string"
              ? data.message
              : "The native Internet transport reported an error.",
          );
          break;
        default:
          break;
      }
    });
  }

  async createInvite(
    signalingUrl: string,
    iceTransportPolicy: IceTransportPolicyMode = "all",
  ): Promise<string> {
    this.assertOpen();
    const invite = await this.bridge.createInvite({ signalingUrl, iceTransportPolicy });
    await this.refreshSnapshot();
    return invite;
  }

  async joinInvite(code: string): Promise<void> {
    this.assertOpen();
    await this.bridge.joinInvite(code);
    await this.refreshSnapshot();
  }

  async confirmSafetyCode(): Promise<InternetSessionSnapshot> {
    this.assertOpen();
    this.snapshotValue = await this.bridge.confirmSafetyCode();
    this.callbacks.onState(this.snapshotValue);
    return this.snapshotValue;
  }

  async sendFile(fileName: string): Promise<void> {
    this.assertOpen();
    await this.bridge.sendFile(fileName);
  }

  async acceptIncomingFile(): Promise<boolean> {
    this.assertOpen();
    const offer = this.incomingOffer;
    if (!offer) throw new Error("There is no incoming Internet file offer.");
    const received = await this.bridge.acceptIncomingFile(offer.fileName);
    if (!received) return false;
    this.incomingOffer = null;
    this.callbacks.onIncomingFile(null);
    return true;
  }

  async rejectIncomingFile(): Promise<void> {
    this.assertOpen();
    if (!this.incomingOffer) return;
    await this.bridge.rejectIncomingFile();
    this.incomingOffer = null;
    this.callbacks.onIncomingFile(null);
  }

  async cancelTransfer(): Promise<void> {
    this.assertOpen();
    await this.bridge.cancelTransfer();
    this.incomingOffer = null;
    this.callbacks.onIncomingFile(null);
  }

  async close(): Promise<void> {
    if (this.closed) return;
    let closeError: unknown;
    try {
      // Even after a remote FAILED/CLOSED event the native AppState slot still
      // needs to be released by the explicit close command.
      await this.bridge.close();
    } catch (error) {
      closeError = error;
    } finally {
      this.closed = true;
      this.terminal = true;
      this.unsubscribe();
      this.incomingOffer = null;
      this.callbacks.onIncomingFile(null);
      this.snapshotValue = {
        ...this.snapshotValue,
        status: "CLOSED",
        invite: null,
        secure: false,
        localConfirmed: false,
        remoteConfirmed: false,
        detail: "Internet peer session closed.",
      };
      this.callbacks.onState(this.snapshotValue);
    }
    if (closeError !== undefined) throw closeError;
  }

  snapshot(): InternetSessionSnapshot {
    return this.snapshotValue;
  }

  private async refreshSnapshot(): Promise<void> {
    try {
      this.snapshotValue = await this.bridge.snapshot();
      this.callbacks.onState(this.snapshotValue);
    } catch (error) {
      this.callbacks.onError(
        error instanceof Error ? error.message : String(error),
      );
    }
  }

  private assertOpen(): void {
    if (this.closed || this.terminal) {
      throw new Error("This Internet peer session has already been closed or has failed.");
    }
  }
}
